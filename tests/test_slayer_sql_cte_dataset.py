"""Spec: lang/relations › A CTE is a dataset of its statement."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._capture_fixtures import assert_reads_as, capture_fixture, refused_unread
from tests._slayer_sql_fixtures import BASE_ERROR, MODULE_LOOP, OSSIE, error

shop = capture_fixture()

PER_CUSTOMER = "WITH {name} AS (SELECT customer_id, SUM(amount) AS revenue FROM orders GROUP BY 1) "
BY_REGION = PER_CUSTOMER.format(name="s") + "SELECT {region}, SUM(s.revenue) AS r FROM s GROUP BY 1 ORDER BY 1"


def _stage(name: str) -> dict[str, Any]:
    return {"name": name, "population": "orders", "dimensions": ["orders.customer_id"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue"}]}


@MODULE_LOOP
@pytest.mark.parametrize("region", ["customers.region", "s.customers.region"],
                         ids=["from a dataset the CTE reaches", "from the CTE"])
async def test_a_path_from_a_cte(shop: SlayerQueryEngine, region: str) -> None:
    await assert_reads_as(shop, BY_REGION.format(region=region), [_stage("s"), {
        "population": "s", "dimensions": [region], "metrics": [{"metric": "sum(s.revenue)", "alias": "r"}]}])


@MODULE_LOOP
async def test_a_cte_reached_from_from(shop: SlayerQueryEngine) -> None:
    text = PER_CUSTOMER.format(name="per_customer") + ("SELECT region, AGG(MAX(per_customer.revenue)) AS top "
                                                       "FROM customers GROUP BY 1 ORDER BY 1")
    await assert_reads_as(shop, text, [_stage("per_customer"), {
        "population": "customers", "dimensions": ["customers.region"],
        "metrics": [{"metric": "max(per_customer.revenue)", "alias": "top"}]}])


@MODULE_LOOP
async def test_ossie_keeps_a_cte_a_relation_of_columns(shop: SlayerQueryEngine) -> None:
    refusal = await refused_unread(shop, BY_REGION.format(region="customers.region"), error(BASE_ERROR),
                                   conformance=OSSIE)
    assert "customers.region" in str(refusal)


@MODULE_LOOP
async def test_a_relationship_the_stage_does_not_inherit_is_refused(shop: SlayerQueryEngine) -> None:
    refusal = await refused_unread(shop, "WITH s AS (SELECT status, SUM(amount) AS revenue FROM orders GROUP BY 1) "
                                         "SELECT customers.region, SUM(s.revenue) AS r FROM s GROUP BY 1")
    assert "customers.region" in str(refusal)
