"""The spine renders as an in-SQL generated series on every Tier-1 dialect, never a stored table."""

from __future__ import annotations

import re

import pytest

from slayer.core.query import SlayerQuery

from tests._dev2015_fixtures import DS_GRANULARITIES, TWO_FACTS, cg_orders_dataset, m, spine_datasets, spine_td
from tests._engine_helpers import _engine_generate
from tests._ossie_gate import TIER1_DIALECTS
from tests._time_points_fixtures import PinnedClock

# Each dialect's integer-sequence primitive.
SEQUENCE = {
    "sqlite": r"WITH\s+RECURSIVE",
    "postgres": r"GENERATE_SERIES\s*\(",
    "duckdb": r"\b(RANGE|GENERATE_SERIES)\s*\(",
    "mysql": r"cte_max_recursion_depth",
    # Cross-joined digits: neither a recursive CTE (capped at 1000) nor the ignored SET_VAR hint.
    "mariadb": r"^(?![\s\S]*\bRECURSIVE\b)(?![\s\S]*cte_max_recursion_depth)[\s\S]*\bSELECT\s+0\s+AS\s+d\s+UNION\s+ALL\s+"
               r"SELECT\s+1\s+AS\s+d\b",
    "clickhouse": r"\bnumbers\s*\(",
    "tsql": r"GENERATE_SERIES\s*\(",
    "trino": r"UNNEST\s*\(\s*SEQUENCE\s*\(",
    "presto": r"UNNEST\s*\(\s*SEQUENCE\s*\(",
    "snowflake": r"GENERATOR\s*\(",
    "bigquery": r"GENERATE_ARRAY\s*\(",
    # GENERATE_SERIES runs only on the leader node: a recursive CTE.
    "redshift": r"^(?![\s\S]*\bGENERATE_SERIES\b)[\s\S]*\bWITH\s+RECURSIVE\b",
    # Oracle has no WITH RECURSIVE: a row generator or a recursive CTE without the keyword.
    "oracle": r"^(?![\s\S]*\bWITH\s+RECURSIVE\b)[\s\S]*(\bCONNECT\s+BY\s+LEVEL\b|\b\w+\s*\(\s*\w+\s*\)\s+AS\s*\(\s*SELECT\b)",
    "spark": r"EXPLODE\s*\(\s*SEQUENCE\s*\(",
}


async def _sql(dialect: str, query: dict) -> str:
    models = [cg_orders_dataset()] if query.get("source_model") == "orders" else spine_datasets()
    return await _engine_generate(
        query=SlayerQuery.model_validate(query), dataset=models[0], extra_datasets=models[1:], dialect=dialect, validate=False,
        clock=PinnedClock(), datasource_fields=DS_GRANULARITIES,
    )


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize("granularity", ["month", "quarter_hour"])
async def test_spine_is_a_generated_series(dialect, granularity) -> None:
    sql = await _sql(dialect, {"metrics": TWO_FACTS, "time_dimensions": [spine_td(granularity=granularity)]})
    assert re.search(SEQUENCE[dialect], sql, flags=re.IGNORECASE), sql
    assert not re.search(r"\b(FROM|JOIN)\s+[`\"\[]?time_spine\b", sql, flags=re.IGNORECASE), sql


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
async def test_custom_bucketing_renders(dialect) -> None:
    sql = await _sql(dialect, {
        "population": "orders", "metrics": [m("sum(orders.amount)", "s")],
        "time_dimensions": [{"field": "orders.order_date", "granularity": "fiscal_year"}],
    })
    assert "2000" in sql  # the fiscal year's origin anchors the bucket arithmetic
