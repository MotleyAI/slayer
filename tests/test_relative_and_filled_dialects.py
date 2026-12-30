"""Relative partitions, filled inner levels and filled dimensions build SQL on every Tier-1 dialect.

Specs: queries/partitioned-aggregates › A relative partition_by is the context grain with keys added or removed,
› A filled inner level crosses its fill set with the other keys' tuples; queries/time-spine › A filled spine member;
queries/population › A filled dimension lists every value of its fill set as a row; lang/extensions › WITH FILL fills
a GROUP BY key.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import sqlglot

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.sql.dialects import SQLGLOT_NAMES, dialect_for_ds_type
from slayer.storage.yaml_storage import YAMLStorage

from tests._dev2101_fixtures import emit
from tests._engine_helpers import owned_query_engine
from tests._filled_dimension_fixtures import (
    EMPTY_FILL_SOURCE,
    ROLLUP_FILL,
    SPINE_FILL,
    TIER_MATRIX,
    filled_datasets,
)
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
from tests._tier2_connect import minimal_fields

ZERO_FILLED = f"avg(coalesce(sum(orders.amount, partition_by=plus({FILL_CUSTOMERS})), 0))"
QUERIES = {
    "relative": query("avg(sum(orders.amount, partition_by=plus(orders.customer_id)))",
                      "sum(orders.amount, partition_by=except(orders.order_date))",
                      dimensions=[R], time_dimensions=[MONTH_TD]),
    "fill": query(ZERO_FILLED, time_dimensions=[MONTH_TD]),
    "spine-fill": query(f"avg({FILLED_DAY})", f"max(-change({FILLED_DAY}))", dimensions=[R], filters=JAN_BOUNDS),
}
FILLED_QUERIES = {"tier matrix": TIER_MATRIX, "spine": SPINE_FILL, "empty fill source": EMPTY_FILL_SOURCE}


def _parses(sql: str, *, dialect: str) -> None:
    parse_as = dialect if dialect in SQLGLOT_NAMES else dialect_for_ds_type(dialect).sqlglot_name
    assert sqlglot.parse_one(sql, dialect=parse_as) is not None


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize("name", sorted(QUERIES))
async def test_every_tier1_dialect_builds_the_sql(dialect: str, name: str) -> None:
    _parses(await emit(QUERIES[name], dialect=dialect, datasets=seed_datasets()), dialect=dialect)


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize("name", sorted(FILLED_QUERIES))
async def test_every_tier1_dialect_builds_a_filled_dimension(dialect: str, name: str) -> None:
    _parses(await emit(FILLED_QUERIES[name], dialect=dialect, datasets=filled_datasets()), dialect=dialect)


async def _statement_sql(text: str, *, dialect: str, datasets: list[SlayerDataset], root: Path) -> str:
    storage = YAMLStorage(base_dir=str(root))
    await storage.save_datasource(DatasourceConfig.model_validate(
        {"name": "test", "type": dialect, **minimal_fields(dialect)}))
    for model in datasets:
        await storage.save_dataset(model)
    async with owned_query_engine(storage=storage) as engine:
        response = await engine.execute_slayer_sql(text, dry_run=True)
    assert response.sql is not None
    return response.sql


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
async def test_every_tier1_dialect_builds_a_rollup_fill(dialect: str, tmp_path: Path) -> None:
    sql = await _statement_sql(ROLLUP_FILL, dialect=dialect, datasets=filled_datasets(), root=tmp_path)
    _parses(sql, dialect=dialect)
