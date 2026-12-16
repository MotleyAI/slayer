"""Exact continuous percentiles over DECIMAL columns on DuckDB, on every path SLayer emits them."""

from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._engine_helpers import seed_tables, seeded_exec_engine

X = (10.0, 20.0, 30.0, 40.0, 55.5, 71.3)
Y = (1.0, 2.1)
#: (metric over ``vals``, exact value); native DuckDB truncates to 33.4, 40.7, 35.0, 1.5.
EXACT = [
    ("percentile(vals.x, 0.47)", 33.5),
    ("percentile(vals.x, 0.61)", 40.775),
    ("median(vals.x)", 35.0),
    ("median(vals.y)", 1.55),
]
EXACT_IDS = ["p47", "p61", "median-x", "median-y"]
#: The same values in Mode B ordered-set / ``MEDIAN`` spelling.
MODE_B = [
    ("PERCENTILE_CONT(0.47) WITHIN GROUP (ORDER BY vals.x)", 33.5),
    ("PERCENTILE_CONT(0.61) WITHIN GROUP (ORDER BY vals.x)", 40.775),
    ("MEDIAN(vals.x)", 35.0),
    ("MEDIAN(vals.y)", 1.55),
]


def _seed(db_path: str) -> None:
    rows = [(i, "a", date(2025, 1, i), x, Y[i - 1] if i <= len(Y) else None) for i, x in enumerate(X, start=1)]
    seed_tables(db_path, {"vals": ("id INTEGER, g VARCHAR, d DATE, x DECIMAL(10,1), y DECIMAL(10,1)", rows)})


VALS = SlayerDataset(
    name="vals", sql_table="vals", data_source="test",
    fields=[
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="g", expression="g", datatype=DataType.STRING),
        DatasetField(name="d", expression="d", datatype=DataType.DATE),
        DatasetField(name="x", expression="x", datatype=DataType.DECIMAL),
        DatasetField(name="y", expression="y", datatype=DataType.DECIMAL),
    ],
)


@pytest.fixture
async def engine():
    async with seeded_exec_engine(dialect="duckdb", seed=_seed, datasets=[VALS]) as (eng, _):
        yield eng


def _values(resp: SlayerResponse, column: str = "v") -> list[Any]:
    return [None if row[column] is None else float(row[column]) for row in resp.data]


async def _check(eng: SlayerQueryEngine, query: Any, want: float, column: str = "v") -> None:
    resp = await eng.execute(query)
    got = _values(resp, column)
    assert got, resp.sql
    assert all(v == pytest.approx(want) for v in got), f"{got} != {want}\n{resp.sql}"


@pytest.mark.parametrize(("metric", "want"), EXACT, ids=EXACT_IDS)
async def test_an_aggregate_is_exact(engine: SlayerQueryEngine, metric: str, want: float) -> None:
    await _check(engine, {"population": "vals", "metrics": [{"metric": metric, "alias": "v"}]}, want)


@pytest.mark.parametrize(("metric", "want"), EXACT, ids=EXACT_IDS)
async def test_a_partitioned_aggregate_is_exact(engine: SlayerQueryEngine, metric: str, want: float) -> None:
    partitioned = metric[:-1] + ", partition_by=[])"
    await _check(engine, {"population": "vals", "dimensions": [{"field": "vals.id", "alias": "id"}],
                          "metrics": [{"metric": partitioned, "alias": "v"}]}, want)


@pytest.mark.parametrize(("metric", "want"), EXACT, ids=EXACT_IDS)
async def test_a_time_windowed_aggregate_is_exact(engine: SlayerQueryEngine, metric: str, want: float) -> None:
    windowed = metric[:-1] + ", window='1y')"
    await _check(engine, {"population": "vals", "time_dimensions": [{"field": "vals.d", "granularity": "month"}],
                          "metrics": [{"metric": windowed, "alias": "v"}]}, want)


@pytest.mark.parametrize(("metric", "want"), MODE_B, ids=EXACT_IDS)
async def test_a_mode_b_aggregate_is_exact(engine: SlayerQueryEngine, metric: str, want: float) -> None:
    await _check(engine, {"population": "vals", "metrics": [{"metric": metric, "alias": "v"}]}, want)


@pytest.mark.parametrize(("metric", "want"), MODE_B, ids=EXACT_IDS)
async def test_a_window_over_raw_rows_is_exact(engine: SlayerQueryEngine, metric: str, want: float) -> None:
    await _check(engine, {"population": "vals", "distinct_dimension_values": False,
                          "dimensions": [{"field": "vals.id", "alias": "id"},
                                         {"field": f"{metric} OVER ()", "alias": "v"}]}, want)


@pytest.mark.parametrize(("outer", "column", "want"), [
    ("percentile({}, 0.47)", "x", 33.5),
    ("percentile({}, 0.61)", "x", 40.775),
    ("median({})", "x", 35.0),
    ("median({})", "y", 1.55),
], ids=EXACT_IDS)
async def test_a_reaggregation_is_exact(engine: SlayerQueryEngine, outer: str, column: str, want: float) -> None:
    inner = f"sum(vals.{column}, partition_by=[vals.id])"
    await _check(engine, {"population": "vals", "metrics": [{"metric": outer.format(inner), "alias": "v"}]}, want)


@pytest.mark.parametrize(("metric", "want"), EXACT, ids=EXACT_IDS)
async def test_a_staged_percentile_is_exact_downstream(engine: SlayerQueryEngine, metric: str, want: float) -> None:
    stages = [
        {"name": "per_g", "population": "vals", "dimensions": [{"field": "vals.g", "alias": "g"}],
         "metrics": [{"metric": metric, "alias": "p"}]},
        {"population": "per_g", "metrics": [{"metric": "max(per_g.p)", "alias": "v"}]},
    ]
    await _check(engine, stages, want)


@pytest.mark.parametrize(("expression", "want"), [
    ("PERCENTILE_CONT(0.47) WITHIN GROUP (ORDER BY x)", 33.5),
    ("PERCENTILE_CONT(0.61) WITHIN GROUP (ORDER BY x)", 40.775),
    ("PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY y)", 1.55),
], ids=["p47", "p61", "median-y"])
@pytest.mark.parametrize("over", ["", " OVER ()"], ids=["aggregate", "window"])
async def test_a_slayer_sql_percentile_is_exact(engine: SlayerQueryEngine, expression: str, want: float,
                                                over: str) -> None:
    resp = await engine.execute_slayer_sql(f"SELECT {expression}{over} AS v FROM vals")
    got = _values(resp)
    assert got, resp.sql
    assert all(v == pytest.approx(want) for v in got), f"{got} != {want}\n{resp.sql}"
