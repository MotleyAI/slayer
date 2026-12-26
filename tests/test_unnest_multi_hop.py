"""Spec: queries/joined-relations › An unnest operand reads a path's rows per row of an earlier alias; lang/relations
› UNNEST reads a list's elements or a relationship's rows — a path of several hops."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasetRelationship
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import file_provider, gate_engine
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, run
from tests._slayer_sql_shop import CUSTOMERS, ORDERS
from tests._slayer_sql_unnest_fixtures import LIST_BACKENDS, SHOP_DS, TAGS, lists_only, unnest_datasets

#: Each order's customer: ``c.orders.customer`` is customer ``c`` once per order.
TO_CUSTOMER = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                  cardinality=RelationshipCardinality.MANY_TO_ONE).model_copy(update={"name": "customer"})


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def _backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    base = tmp_path_factory.mktemp(f"hops_{backend}")
    provider = file_provider(backend, base / "db", [ORDERS, CUSTOMERS])
    lists = backend in LIST_BACKENDS
    if lists:
        provider.run(["ALTER TABLE customers ADD COLUMN tags VARCHAR[]",
                      *(f"UPDATE customers SET tags = {value} WHERE id = {key}" for key, value in TAGS.items())])
    customers, orders = unnest_datasets(lists=lists)
    orders = orders.model_copy(update={"relationships": [TO_CUSTOMER]})
    customers = customers.model_copy(update={"relationships": [
        r.model_copy(update={"name": "orders"}) for r in customers.relationships]})
    async with gate_engine(provider, base / "engine", data_source=SHOP_DS, datasets=[customers, orders]) as engine:
        yield engine


def _population(step: dict[str, Any]) -> dict[str, Any]:
    return {"dataset": "customers", "alias": "c", "joins": [step]}


@MODULE_LOOP
async def test_a_two_hop_relationship_path(shop: SlayerQueryEngine, backend: str) -> None:
    query = {"population": _population({"type": "cross", "unnest": "c.orders.customer", "alias": "k"}),
             "dimensions": ["c.region"], "metrics": ["count(*)", "k.customer_count"],
             "order": [{"field": "c.region", "direction": "asc"}]}
    assert_rows(await shop.execute(query), [("APAC", 1, 1), ("EU", 4, 2), ("US", 2, 1)], backend=backend)


@MODULE_LOOP
async def test_a_left_join_with_on_over_two_hops(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT c.id, COUNT(k.id) AS n FROM customers c LEFT JOIN UNNEST(c.orders.customer) "
                               "AS k ON k.tier = 'gold' GROUP BY c.id ORDER BY c.id")
    assert_rows(response, [(1, 2), (2, 0), (3, 0), (4, 1)], backend=backend)


@MODULE_LOOP
async def test_two_hops_in_sql(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT c.region, COUNT(*) AS n FROM customers c CROSS JOIN UNNEST(c.orders.customer) "
                               "AS k GROUP BY c.region ORDER BY c.region")
    assert_rows(response, [("APAC", 1), ("EU", 4), ("US", 2)], backend=backend)


@MODULE_LOOP
async def test_two_hops_as_a_correlated_subquerys_from(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.orders.customer) "
                               "AS k WHERE k.tier = 'gold') ORDER BY c.id")
    assert_rows(response, [(1,), (4,)], backend=backend)


@MODULE_LOOP
async def test_a_list_after_a_hop(shop: SlayerQueryEngine, backend: str) -> None:
    """Customers 1 and 2 have two orders each: their tags repeat once per order."""
    lists_only(backend)
    response = await run(shop, "SELECT tag, COUNT(*) AS n FROM customers c "
                               "CROSS JOIN UNNEST(c.orders.customer.tags) AS u(tag) GROUP BY tag ORDER BY tag")
    assert_rows(response, [("a", 2), ("b", 6)], backend=backend)


@MODULE_LOOP
async def test_a_list_in_the_middle_is_refused(shop: SlayerQueryEngine, backend: str) -> None:
    lists_only(backend)
    query = {"population": _population({"type": "cross", "unnest": "c.tags.orders", "alias": "k"}),
             "metrics": ["count(*)"]}
    with pytest.raises(Exception) as raised:
        await shop.execute(query)
    assert "c.tags.orders" in str(raised.value)
