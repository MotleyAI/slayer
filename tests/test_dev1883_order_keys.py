"""``date_trunc('<unit>', col)`` order entries resolve to the projected time dimension's bucket (spec: queries/time-dimensions)."""
import pytest

from slayer.core.query import SlayerQuery
from tests import _dev1883_fixtures as fx


@pytest.fixture
async def exec_engine():
    async with fx.exec_engine() as engine:
        yield engine


def _month_query(order_field: str, direction: str = "desc") -> SlayerQuery:
    return fx.q(
        population="orders",
        time_dimensions=[{"field": "orders.created_at", "granularity": "month"}],
        metrics=[{"metric": "sum(orders.amount)"}],
        order=[{"field": order_field, "direction": direction}],
    )


class TestOrderByProjectedBucket:
    async def test_functional_order_matches_column_name_order(self, exec_engine) -> None:
        by_functional = await exec_engine.execute(_month_query("date_trunc('month', orders.created_at)"))
        by_column = await exec_engine.execute(_month_query("orders.created_at"))
        assert by_functional.data == by_column.data
        assert [r["orders.created_at"] for r in by_functional.data] == [
            "2025-03-01 00:00:00", "2024-02-01 00:00:00", "2024-01-01 00:00:00",
        ]

    async def test_functional_order_over_functional_projection(self, exec_engine) -> None:
        resp = await exec_engine.execute(fx.q(
            population="orders",
            dimensions=["date_trunc('month', orders.created_at)"],
            metrics=[{"metric": "sum(orders.amount)"}],
            order=[{"field": "date_trunc('month', orders.created_at)", "direction": "asc"}],
        ))
        assert [r["orders.created_at"] for r in resp.data] == [
            "2024-01-01 00:00:00", "2024-02-01 00:00:00", "2025-03-01 00:00:00",
        ]


class TestOrderWithoutMatchingTimeDimension:
    async def test_no_time_dimension_on_column_errors_with_remedy(
        self, exec_engine,
    ) -> None:
        query = fx.q(
            population="orders",
            dimensions=["orders.status"],
            metrics=[{"metric": "sum(orders.amount)"}],
            order=[{"field": "date_trunc('month', orders.created_at)", "direction": "desc"}],
        )
        with pytest.raises(ValueError) as ei:
            await exec_engine.execute(query)
        msg = str(ei.value)
        assert "created_at" in msg
        assert "month" in msg
        assert "time_dimension" in msg or "time dimension" in msg.lower(), (
            f"error must name the projected-time-dimension remedy: {msg}"
        )

    async def test_granularity_mismatch_errors_with_remedy(self, exec_engine) -> None:
        query = _month_query("date_trunc('year', orders.created_at)")
        with pytest.raises(ValueError) as ei:
            await exec_engine.execute(query)
        msg = str(ei.value)
        assert "created_at" in msg
        assert "year" in msg
        assert "time_dimension" in msg or "time dimension" in msg.lower(), (
            f"error must name the projected-time-dimension remedy: {msg}"
        )
