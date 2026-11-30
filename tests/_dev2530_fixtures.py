"""Executed window scenarios for Snowflake, BigQuery and DuckDB (spec: queries/window-functions).

Rows: ``tests/_dev2457_fixtures.py``. On a shared server schema the tables are ``w_<name>``.
"""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any

from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1737_fixtures import TableSpec, server_table_statements
from tests._dev2457_fixtures import (
    DAYS,
    ORDERS,
    SCORES,
    TIES,
    by,
    column,
    day,
    ints,
    orders_dataset,
    raw,
    run,
    scores_dataset,
    ties_dataset,
)
from tests._dev2457_matrix import CASES, WindowCase, assert_typed_refusal

SERVER_TABLES = (ORDERS, SCORES, TIES)
OFFSET_CASES: list[WindowCase] = [c for c in CASES if c.case_id.startswith("offset|")]
ORDER_IDS = range(1, 8)
REGION_OF_ID = {1: "EU", 2: "EU", 3: "EU", 4: "US", 5: "US", 6: "US", 7: "AS"}
DAY_OF_ID = {i: DAYS[(i - 1) % 3] for i in ORDER_IDS}


def server_statements(backend: str, *, prefix: str = "") -> list[str]:
    """Seed statements for ``w_orders``, ``w_scores`` and ``w_ties``, each table named ``prefix`` + its name."""
    return [s for t in SERVER_TABLES
            for s in server_table_statements(TableSpec(name=f"{prefix}w_{t.name}", columns=t.columns, rows=t.rows),
                                             backend=backend)]


def server_datasets(*, data_source: str) -> list[SlayerDataset]:
    return [orders_dataset(data_source=data_source, sql_table="w_orders", relationships=[]),
            scores_dataset(data_source=data_source).model_copy(update={"sql_table": "w_scores"}),
            ties_dataset(data_source=data_source).model_copy(update={"sql_table": "w_ties"})]


async def check_snowflake_value_functions(engine: SlayerQueryEngine) -> None:
    """Scenario "Value functions over RANGE frames on Snowflake"."""
    at = "orders.ordered_at"
    own = DAY_OF_ID
    cases = {
        f"LAST_VALUE({at}) OVER (ORDER BY {at})": own,
        f"NTH_VALUE({at}, 2) OVER (ORDER BY {at} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)":
            dict.fromkeys(ORDER_IDS, DAYS[0]),
        f"NTH_VALUE({at}, 4) OVER (ORDER BY {at})": {i: None if i in (1, 4, 7) else DAYS[1] for i in ORDER_IDS},
        f"FIRST_VALUE({at}) OVER (ORDER BY {at} RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)": own,
        f"NTH_VALUE({at}, 2) OVER (ORDER BY {at} RANGE BETWEEN CURRENT ROW AND CURRENT ROW)": own,
    }
    for expression, want in cases.items():
        got = {i: day(v) for i, v in (await column(engine, "orders", expression)).items()}
        assert got == want, expression


async def check_peer_groups_share_a_value(engine: SlayerQueryEngine) -> None:
    """Rows tied on the sort key (NULL keys included) carry one value, drawn from their running frame."""
    groups = {"ASC": ({3, 4}, {1, 2}), "DESC": ({1, 2}, {3, 4})}
    for direction, (first, second) in groups.items():
        for expression, frame_of in (
            (f"LAST_VALUE(ties.id) OVER (ORDER BY ties.a {direction})", {0: first, 1: second}),
            (f"NTH_VALUE(ties.id, 2) OVER (ORDER BY ties.a {direction})", {0: first, 1: first}),
        ):
            got = ints(by(await run(engine, raw("ties", expression))))
            for index, group in enumerate((first, second)):
                values = {got[i] for i in group}
                assert len(values) == 1, (expression, got)
                assert values <= frame_of[index], (expression, got)


async def check_orderless_peers(engine: SlayerQueryEngine) -> None:
    """Scenario "An orderless window on Snowflake" (also DuckDB)."""
    assert ints(await column(engine, "orders", "RANK() OVER (PARTITION BY orders.region)")) == dict.fromkeys(
        ORDER_IDS, 1)
    running = "SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
    assert ints(await column(engine, "orders", running)) == dict.fromkeys(ORDER_IDS, 280)
    assert await column(engine, "orders", "FIRST_VALUE(orders.region) OVER (PARTITION BY orders.region)") == \
        REGION_OF_ID


async def check_snowflake_nth_value_refusal(engine: SlayerQueryEngine) -> None:
    """Scenario "A frame Snowflake cannot run NTH_VALUE over is refused"."""
    expression = "NTH_VALUE(orders.amount, 2) OVER (ORDER BY orders.amount RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)"
    await assert_typed_refusal(engine, "orders", expression, "(?i)range", "Snowflake")


async def check_bigquery_range_null_placement(engine: SlayerQueryEngine) -> None:
    """Scenario "A RANGE frame on BigQuery places NULLs through a sort key"."""
    cases = {
        "SUM(scores.score) OVER (ORDER BY scores.score)": {1: 15, 2: 15, 3: 5},
        "SUM(scores.score) OVER (ORDER BY scores.score DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)":
            {1: 10, 2: None, 3: 15},
        "SUM(scores.score) OVER (ORDER BY scores.score NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)":
            {1: 10, 2: None, 3: 5},
    }
    for expression, want in cases.items():
        assert ints(await column(engine, "scores", expression)) == want, expression
    refused = "SUM(scores.score) OVER (ORDER BY scores.score RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)"
    await assert_typed_refusal(engine, "scores", refused, re.escape("scores.score"), "BigQuery")


async def check_bigquery_orderless(engine: SlayerQueryEngine) -> None:
    """Scenario "An orderless window on BigQuery"."""
    running = "SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
    assert ints(await column(engine, "orders", running)) == dict.fromkeys(ORDER_IDS, 280)
    numbers = ints(await column(engine, "orders", "ROW_NUMBER() OVER (PARTITION BY orders.region)"))
    per_region: dict[str, list[Any]] = defaultdict(list)
    for i, n in numbers.items():
        per_region[REGION_OF_ID[i]].append(n)
    assert {r: sorted(ns) for r, ns in per_region.items()} == {"EU": [1, 2, 3], "US": [1, 2, 3], "AS": [1]}
    await assert_typed_refusal(engine, "orders", "LAG(orders.amount) OVER ()", "LAG", "BigQuery")


async def check_measure_nth_value_over_ties(engine: SlayerQueryEngine) -> None:
    """A measure-level NTH_VALUE over grouped cells tied on its key: peers share one value, NULL below ``n`` rows."""
    resp = await run(engine, {
        "population": "orders",
        "dimensions": [{"field": "orders.region", "alias": "r"}, {"field": "orders.ordered_at", "alias": "d"},
                       {"field": "orders.customer_id", "alias": "c"}],
        "metrics": [{"metric": "NTH_VALUE(SUM(orders.amount), {n}) OVER (PARTITION BY orders.region "
                               "ORDER BY orders.customer_id)", "alias": "m"}],
        "variables": {"n": 2},
    })
    got = {(row["r"], day(row["d"])): None if row["m"] is None else int(row["m"]) for row in resp.data}
    assert len(got) == 7, resp.data
    eu = {got[("EU", d)] for d in DAYS}
    assert len(eu) == 1, got
    assert eu <= {10, 20}, got
    us_c3 = {got[("US", d)] for d in DAYS[1:]}
    assert got[("US", DAYS[0])] is None, got
    assert len(us_c3) == 1, got
    assert us_c3 <= {50, 60}, got
    assert got[("AS", DAYS[0])] is None, got
