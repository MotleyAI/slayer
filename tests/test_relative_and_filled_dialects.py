"""Relative partitions and filled inner levels build SQL on every Tier-1 dialect.

Specs: queries/partitioned-aggregates › A relative partition_by is the context grain with keys added or removed,
› A filled inner level crosses its fill set with the other keys' tuples; queries/time-spine › A filled spine member.
"""

from __future__ import annotations

import pytest
import sqlglot

from slayer.sql.dialects import SQLGLOT_NAMES, dialect_for_ds_type

from tests._dev2101_fixtures import emit
from tests._ossie_gate import TIER1_DIALECTS
from tests._relative_grain_fixtures import (
    FILL_CUSTOMERS,
    FILLED_DAY,
    JAN_BOUNDS,
    MONTH_TD,
    R,
    query,
    seed_datasets,
)

ZERO_FILLED = f"avg(coalesce(sum(orders.amount, partition_by=plus({FILL_CUSTOMERS})), 0))"
QUERIES = {
    "relative": query("avg(sum(orders.amount, partition_by=plus(orders.customer_id)))",
                      "sum(orders.amount, partition_by=except(orders.order_date))",
                      dimensions=[R], time_dimensions=[MONTH_TD]),
    "fill": query(ZERO_FILLED, time_dimensions=[MONTH_TD]),
    "spine-fill": query(f"avg({FILLED_DAY})", f"max(-change({FILLED_DAY}))", dimensions=[R], filters=JAN_BOUNDS),
}


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize("name", sorted(QUERIES))
async def test_every_tier1_dialect_builds_the_sql(dialect: str, name: str) -> None:
    sql = await emit(QUERIES[name], dialect=dialect, datasets=seed_datasets())
    parse_as = dialect if dialect in SQLGLOT_NAMES else dialect_for_ds_type(dialect).sqlglot_name
    assert sqlglot.parse_one(sql, dialect=parse_as) is not None
