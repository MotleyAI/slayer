"""An ungrained aggregate in a filter is grounded at the query's dimensions (spec: queries/positions › A filter over
attached constituents equals the computed-dimension route › An ungrained aggregate is grounded at the query's
dimensions), and the ``cell`` helper those suites read results with."""

from __future__ import annotations

import pytest

from slayer.core.errors import ComputedDimensionError

from tests._dev1997_fixtures import (
    ABOVE_REGION_AVG,
    ABOVE_UNGRAINED_AVG,
    WORKAROUND_FILTER,
    N,
    S,
    cell,
    run,
    table,
    workaround,
)

REGION = "orders.region"


async def test_the_filter_equals_the_grounded_computed_dimension(exec_engine) -> None:
    got = table(await run(exec_engine, dimensions=[REGION], metrics=[N, S], filters=[ABOVE_UNGRAINED_AVG]))
    grounded = table(
        await run(exec_engine, dimensions=[REGION, workaround(ABOVE_REGION_AVG)], metrics=[N, S],
                  filters=[WORKAROUND_FILTER]),
        drop=("above",),
    )
    assert got == grounded == [{REGION: "North", "n": 2, "s": 70.0}]


async def test_the_ungrained_computed_dimension_stays_refused(exec_engine) -> None:
    dimensions = [REGION, workaround(ABOVE_UNGRAINED_AVG)]
    with pytest.raises(ComputedDimensionError):
        await run(exec_engine, dimensions=dimensions, metrics=[N], filters=[WORKAROUND_FILTER])


class TestCell:
    def test_a_missing_column_never_matches_null(self) -> None:
        with pytest.raises(AssertionError, match="0 rows match"):
            cell([{"a": 1}], b=None)

    def test_a_null_column_matches_null(self) -> None:
        assert cell([{"a": 1, "b": None}], b=None) == {"a": 1, "b": None}

    def test_double_underscore_stands_for_a_dot(self) -> None:
        assert cell([{"orders.region": "North"}], orders__region="North") == {"orders.region": "North"}
