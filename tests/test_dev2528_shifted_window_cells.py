"""A windowed producer's cells under a time shift over the spine: no cell depends on the frame start."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Optional

import pytest
import pytest_asyncio
from pydantic import BaseModel

from slayer.core.enums import DataType
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2015_fixtures import (
    BACKENDS, ORDERS_ROWS, bucket_key, m, num, spine_datasets, spine_engine, spine_query, spine_tables, value,
)
from tests._module_engines import MODULE_LOOP, checked

SW = "sum(orders.amount, window='60d')"
CW = "count(orders.id, window='60d')"
END = "2025-06-30"
FEB, MAR, APR = "2025-02-01", "2025-03-01", "2025-04-01"


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def spine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """Read-only, one per backend per module."""
    async with checked(spine_engine(request.param)) as eng:
        yield eng


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def ts_spine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed with the orders' time a TIMESTAMP column."""
    async with checked(spine_engine(request.param, tables=spine_tables(date_type="TIMESTAMP"),
                                    datasets=spine_datasets(date_type=DataType.DATETIME))) as eng:
        yield eng


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def e_spine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed plus an E order on 2025-01-25, which no 60-day window of April or later holds."""
    rows = [*ORDERS_ROWS, (len(ORDERS_ROWS) + 1, 3, "2025-01-25", 10.0)]
    async with checked(spine_engine(request.param, tables=spine_tables(orders_rows=rows))) as eng:
        yield eng


class Run(BaseModel):
    """``{(region, month) or (month,): values}`` and the response's ``row_sources``."""

    cells: dict[tuple, tuple]
    row_sources: Optional[list[str]] = None


async def run(engine: SlayerQueryEngine, metrics: dict[str, str], start: str, *,
              population: bool = True, by_region: bool = True) -> Run:
    extra: dict[str, Any] = {}
    if population:
        extra["population"] = "customers"
    if by_region:
        extra["dimensions"] = ["customers.region"]
    query = spine_query(metrics=[m(expr, alias) for alias, expr in metrics.items()],
                        date_range=[start, END], **extra)
    resp = await engine.execute(query)
    cells: dict[tuple, tuple] = {}
    for row in resp.data:
        key = (*([value(row, "region")] if by_region else []), bucket_key(row["time_spine.timestamp"]))
        assert key not in cells, key
        cells[key] = tuple(num(value(row, alias)) for alias in metrics)
    return Run(cells=cells, row_sources=resp.row_sources)


def assert_agree(early: Run, late: Run) -> None:
    """From ``late``'s first bucket on, both runs return the same cells reading the same, with the same ``row_sources``."""
    assert late.cells
    first = min(k[-1] for k in late.cells)
    assert {k: v for k, v in early.cells.items() if k[-1] >= first} == late.cells
    assert early.row_sources == late.row_sources


async def _keeps_a_group_whose_window_reaches_before_the_moved_frame(engine: SlayerQueryEngine) -> None:
    metrics = {"v": f"time_shift({SW}, -1)"}
    feb, mar = await run(engine, metrics, FEB), await run(engine, metrics, MAR)
    for r in (feb, mar):
        assert r.cells[("N", "2025-03")] == (170.0,)
        assert r.cells[("S", "2025-03")] == (50.0,)
        assert ("E", "2025-03") in r.cells
    assert_agree(feb, mar)


@MODULE_LOOP
async def test_a_shifted_window_keeps_a_group_whose_window_reaches_before_the_moved_frame(
        spine: SlayerQueryEngine) -> None:
    await _keeps_a_group_whose_window_reaches_before_the_moved_frame(spine)


@MODULE_LOOP
async def test_a_shifted_window_on_a_timestamp_axis_keeps_the_group(ts_spine: SlayerQueryEngine) -> None:
    await _keeps_a_group_whose_window_reaches_before_the_moved_frame(ts_spine)


@MODULE_LOOP
async def test_a_shifted_windowed_count_and_its_change_are_independent_of_the_frame_start(
        spine: SlayerQueryEngine) -> None:
    metrics = {"shift": f"time_shift({CW}, -1)", "change": f"change({CW})", "pct": f"change_pct({CW})"}
    feb, mar = await run(spine, metrics, FEB), await run(spine, metrics, MAR)
    for r in (feb, mar):
        assert r.cells[("S", "2025-03")][:2] == (1.0, -1.0)
    pct = feb.cells[("S", "2025-03")][2]
    assert pct is not None
    assert mar.cells[("S", "2025-03")][2] == pct
    assert_agree(feb, mar)


@MODULE_LOOP
@pytest.mark.parametrize("wrap", ["{}", "sum({})"], ids=["metric", "inside-aggregation"])
async def test_an_inferred_query_keeps_the_groups_a_shifted_window_supplies(
        spine: SlayerQueryEngine, wrap: str) -> None:
    metrics = {"v": wrap.format(f"time_shift({SW}, -1)")}
    feb = await run(spine, metrics, FEB, population=False)
    mar = await run(spine, metrics, MAR, population=False)
    assert mar.cells == {
        ("N", "2025-03"): (170.0,), ("N", "2025-04"): (70.0,), ("N", "2025-05"): (None,), ("N", "2025-06"): (None,),
        ("S", "2025-03"): (50.0,), ("S", "2025-04"): (None,), ("S", "2025-05"): (None,), ("S", "2025-06"): (None,),
    }
    assert_agree(feb, mar)


@MODULE_LOOP
async def test_a_dimensionless_shifted_window_reads_every_groups_rows(spine: SlayerQueryEngine) -> None:
    metrics = {"v": f"time_shift({SW}, -1)"}
    feb = await run(spine, metrics, FEB, by_region=False)
    mar = await run(spine, metrics, MAR, by_region=False)
    assert feb.cells[("2025-03",)] == mar.cells[("2025-03",)] == (220.0,)
    assert_agree(feb, mar)


@MODULE_LOOP
@pytest.mark.parametrize(("metric", "starts", "cell"), [
    (f"time_shift({SW}, 1)", ("2024-12-01", "2025-01-01"), "2025-01"),
    (f"time_shift(time_shift({SW}, -1), -1)", (FEB, APR), "2025-04"),
], ids=["forward", "nested"])
async def test_a_forward_or_nested_shift_of_a_window_is_independent_of_the_frame_start(
        spine: SlayerQueryEngine, metric: str, starts: tuple[str, str], cell: str) -> None:
    early, late = [await run(spine, {"v": metric}, s) for s in starts]
    for r in (early, late):
        assert r.cells[("N", cell)] == (170.0,)
        assert r.cells[("S", cell)] == (50.0,)
    assert_agree(early, late)


@MODULE_LOOP
async def test_under_a_shift_a_rank_over_a_window_ranks_the_groups_its_windows_reach(
        spine: SlayerQueryEngine) -> None:
    r = await run(spine, {"v": f"time_shift(rank({CW}, direction='asc'), -1)"}, APR)
    months = ("2025-04", "2025-05", "2025-06")
    assert r.cells == {
        **dict(zip([("N", mo) for mo in months], [(3.0,), (1.0,), (1.0,)])),
        **{(g, mo): (None,) for g in ("S", "E") for mo in months},
    }


@MODULE_LOOP
async def test_under_a_shift_a_rank_over_a_windowed_outer_ranks_no_group_with_empty_windows(
        spine: SlayerQueryEngine) -> None:
    r = await run(spine, {"v": "time_shift(rank(sum(count(orders.id), window='60d'), direction='asc'), -1)"},
                  "2025-05-01")
    assert r.cells == {(g, mo): (None,) for g in ("N", "S", "E") for mo in ("2025-05", "2025-06")}


@MODULE_LOOP
async def test_under_a_shift_a_rank_over_a_two_dataset_windowed_outer_ranks_the_groups_its_windows_reach(
        e_spine: SlayerQueryEngine) -> None:
    metrics = {"v": "time_shift(rank(sum(count(orders.id) + count(returns.id), window='60d'), direction='asc'), -1)"}
    apr, may = await run(e_spine, metrics, APR), await run(e_spine, metrics, "2025-05-01")
    assert may.cells == {
        ("N", "2025-05"): (1.0,), ("N", "2025-06"): (4.0,), ("S", "2025-05"): (1.0,), ("S", "2025-06"): (1.0,),
        ("E", "2025-05"): (None,), ("E", "2025-06"): (None,),
    }
    assert_agree(apr, may)
