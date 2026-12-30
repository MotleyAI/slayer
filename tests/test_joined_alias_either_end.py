"""Spec: queries/joined-relations › References into a joined relation — a path beyond an alias follows its operand's
relationships from either end, whichever dataset declares them."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2501_fixtures import join, joined
from tests._list_fix_fixtures import (
    DECLARED_ON, REPEATED_AND_NULL, assert_no_minted_name, either_end_datasets, either_end_engine, either_end_fixture,
)
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows

shop = either_end_fixture()
placed = either_end_fixture("placed", sides=("customers",), edge="placed")
keyless = either_end_fixture("keyless", sides=("orders",), keyed=False)
repeated = either_end_fixture("repeated", statements=REPEATED_AND_NULL)
#: Customer 3, who holds no tags, places an order of 100.
untagged = either_end_fixture("untagged", statements=(
    "INSERT INTO orders VALUES (4, 3, 100.0, TIMESTAMP '2024-04-09 12:00:00', DATE '2024-04-10', 9)",))

TAGS = {"type": "cross", "unnest": "c.tags", "alias": "e"}
#: ``customers c`` beside each element of ``c.tags``.
TAGGED = joined("customers", "c", TAGS)
#: ``orders o`` beside one row of ``products``.
ORDERS = joined("orders", "o", join("inner", "products", "p", on="p.id = 1"))
SELF = joined("customers", "c", join("inner", "customers", "d", on="c.id < d.id"))
BY_TAG = {"population": TAGGED, "dimensions": ["e.e"], "order": [{"field": "e.e", "direction": "asc"}]}
BY_NAME = {"population": ORDERS, "dimensions": ["o.customers.name"],
           "order": [{"field": "o.customers.name", "direction": "asc"}]}
ORDERS_BY_TAG = {**BY_TAG, "metrics": ["sum(c.orders.amount)", "count(*)"]}


def _kinds(response: SlayerResponse) -> list[str]:
    return [str(warning.kind) for warning in response.warnings]


async def _rows(engine: SlayerQueryEngine, query: Any, want: Sequence[Sequence[Any]]) -> SlayerResponse:
    response = await engine.execute(query)
    assert_rows(response, want, backend="duckdb")
    return response


@MODULE_LOOP
async def test_a_relationship_declared_on_the_other_dataset(shop: SlayerQueryEngine) -> None:
    response = await _rows(shop, ORDERS_BY_TAG, [("a", 15.0, 1), ("b", 35.0, 2)])
    assert _kinds(response) == ["associated"]


@MODULE_LOOP
async def test_a_to_one_path_declared_on_the_other_dataset(shop: SlayerQueryEngine) -> None:
    await _rows(shop, {**BY_NAME, "metrics": ["count(*)", "sum(o.amount)"]}, [("Ann", 2, 15.0), ("Bob", 1, 20.0)])


@MODULE_LOOP
async def test_a_filter_through_the_path(shop: SlayerQueryEngine) -> None:
    await _rows(shop, {**BY_TAG, "metrics": ["count(*)"], "filters": ["c.orders.amount > 6"]}, [("a", 1), ("b", 2)])


@MODULE_LOOP
async def test_a_dataset_one_alias_reaches(shop: SlayerQueryEngine) -> None:
    response = await _rows(shop, {**BY_TAG, "metrics": ["sum(orders.amount)"]}, [("a", 15.0), ("b", 35.0)])
    assert "unrelated_dataset" not in _kinds(response)


@MODULE_LOOP
async def test_an_alias_named_as_its_dataset(shop: SlayerQueryEngine) -> None:
    population = joined("customers", None, {**TAGS, "unnest": "customers.tags"})
    await _rows(shop, {**BY_TAG, "population": population, "metrics": ["sum(customers.orders.amount)", "count(*)"]},
                [("a", 15.0, 1), ("b", 35.0, 2)])


@MODULE_LOOP
async def test_an_operand_with_no_primary_key(keyless: SlayerQueryEngine) -> None:
    await _rows(keyless, ORDERS_BY_TAG, [("a", 15.0, 1), ("b", 35.0, 2)])


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="repeated_key", params=DECLARED_ON)
async def repeated_key_fixture(request: pytest.FixtureRequest,
                               tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """``customers`` holds only ``id`` and no primary key, two of its rows are customer 1, and its relationship is
    trusted."""
    datasets = [d.model_copy(update={"fields": [f for f in d.fields if f.name == "id"]}) if d.name == "customers" else d
                for d in either_end_datasets(request.param, keyed=False, trusted=True)]
    async with either_end_engine(tmp_path_factory.mktemp(f"repeated_key_{request.param}"), request.param,
                                 datasets=datasets,
                                 statements=("INSERT INTO customers VALUES (1, 'Ann', 'gold', ['z'])",)) as engine:
        yield engine


@MODULE_LOOP
async def test_a_keyless_operand_whose_rows_repeat_the_relationships_key(repeated_key: SlayerQueryEngine) -> None:
    population = joined("customers", "c", join("inner", "products", "p", on="p.id = 1"))
    await _rows(repeated_key, {"population": population, "dimensions": ["c.id"],
                               "metrics": ["sum(c.orders.amount)", "count(*)"],
                               "order": [{"field": "c.id", "direction": "asc"}]},
                [(1, 15.0, 2), (2, 20.0, 1), (3, None, 1)])


@MODULE_LOOP
async def test_a_named_relationship_from_both_ends(placed: SlayerQueryEngine) -> None:
    await _rows(placed, {**BY_TAG, "metrics": ["sum(c.placed.amount)"]}, [("a", 15.0), ("b", 35.0)])
    await _rows(placed, {**BY_NAME, "metrics": ["count(*)"]}, [("Ann", 2), ("Bob", 1)])


@MODULE_LOOP
async def test_through_a_raw_row_stage(shop: SlayerQueryEngine) -> None:
    stage = {"name": "s", "population": TAGGED, "dimensions": ["c.id", {"field": "e.e", "alias": "tag"}],
             "distinct_dimension_values": False}
    reader = {"population": "s", "dimensions": ["s.tag"], "metrics": ["sum(s.c.orders.amount)", "count(s.*)"],
              "order": [{"field": "s.tag", "direction": "asc"}]}
    await _rows(shop, [stage, reader], [("a", 15.0, 1), ("b", 35.0, 2)])


@MODULE_LOOP
async def test_repeated_elements_and_a_null_key(repeated: SlayerQueryEngine) -> None:
    await _rows(repeated, ORDERS_BY_TAG, [("a", 15.0, 1), ("b", 35.0, 4)])


@MODULE_LOOP
@pytest.mark.parametrize("query", [
    {"population": SELF, "dimensions": ["c.name"], "metrics": ["sum(orders.amount)"]},
    {"population": SELF, "dimensions": ["orders.amount"], "metrics": ["count(*)"]},
    {"population": SELF, "dimensions": ["c.name"], "metrics": ["count(*)"], "filters": ["orders.amount > 6"]},
], ids=["an aggregation's source", "a dimension", "a filter"])
async def test_a_dataset_several_aliases_reach(shop: SlayerQueryEngine, query: dict[str, Any]) -> None:
    with pytest.raises(SlayerError) as raised:
        await shop.execute(query)
    text = str(raised.value)
    for candidate in ("c.orders.amount", "d.orders.amount"):
        assert f"'{candidate}'" in text, text
    assert "__slayer_" not in text, text
    assert_no_minted_name(text)


@MODULE_LOOP
@pytest.mark.xfail(strict=True, reason="DEV-2834: an ungrouped measure past an alias is not restricted to the join's rows")
async def test_an_ungrouped_measure_past_an_alias_reads_the_joined_rows_only(untagged: SlayerQueryEngine) -> None:
    await _rows(untagged, {"population": TAGGED, "metrics": ["sum(c.orders.amount)"]}, [(35.0,)])
