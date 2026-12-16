"""A typing failure names why each typing failed.

An expression valid in no typing fails with a clear typing error (never a
deferred-shape ``NotImplementedError`` and never a silent wrong result); raw
rows have no metric position, so an aggregate there is refused.
"""

from __future__ import annotations

import pytest

from slayer.core.errors import DistinctDimensionValuesError

from tests._dev1865_fixtures import q


class TestRawRowsHaveNoMeasurePosition:
    async def test_filter_on_measure_in_raw_rows_errors(self, exec_engine) -> None:
        query = q(
            dimensions=["orders.status"],
            distinct_dimension_values=False,
            filters=["sum(orders.amount) > 100"],
        )
        with pytest.raises(DistinctDimensionValuesError) as ei:
            await exec_engine.execute(query)
        assert "metric" in str(ei.value).lower()

    async def test_order_on_measure_in_raw_rows_errors(self, exec_engine) -> None:
        # An aggregate order target is valid as neither field nor metric when the
        # query has no metric position — rejected, never silently unsorted.
        query = q(
            dimensions=["orders.status"],
            distinct_dimension_values=False,
            order=[{"field": "sum(orders.amount)", "direction": "desc"}],
        )
        with pytest.raises(DistinctDimensionValuesError) as ei:
            await exec_engine.execute(query)
        assert "metric" in str(ei.value).lower()
