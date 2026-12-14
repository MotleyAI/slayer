"""The ``date_trunc`` form is byte-identical downstream to explicit ``TimeDimension`` (spec: queries/time-dimensions)."""
import pytest

from slayer.core.query import SlayerQuery
from tests import _dev1883_fixtures as fx
from slayer.engine.query_engine import SlayerQueryEngine


@pytest.fixture
async def engine(tmp_path):
    return await fx.build_engine(tmp_path)


@pytest.fixture
async def exec_engine():
    async with fx.exec_engine() as engine:
        yield engine


def _functional() -> SlayerQuery:
    return fx.q(
        population="orders",
        dimensions=["date_trunc('month', orders.created_at)"],
        metrics=[{"metric": "sum(orders.amount)"}],
    )


def _explicit() -> SlayerQuery:
    return fx.q(
        population="orders",
        time_dimensions=[{"field": "orders.created_at", "granularity": "month"}],
        metrics=[{"metric": "sum(orders.amount)"}],
    )


class TestEquivalence:
    async def test_generated_sql_identical(self, engine) -> None:
        functional = await engine.execute(_functional(), dry_run=True)
        explicit = await engine.execute(_explicit(), dry_run=True)
        assert functional.sql == explicit.sql

    async def test_rows_and_result_key_identical(self, exec_engine: SlayerQueryEngine) -> None:
        functional = await exec_engine.execute(_functional())
        explicit = await exec_engine.execute(_explicit())
        assert functional.columns == explicit.columns
        assert functional.data == explicit.data
        assert functional.columns == ["orders.created_at", "orders.amount_sum"]
        assert {
            r["orders.created_at"]: r["orders.amount_sum"] for r in functional.data
        } == fx.MONTH_SUMS

    async def test_string_time_dimensions_entry_sql_identical(self, engine) -> None:
        string_form = fx.q(
            population="orders",
            time_dimensions=["date_trunc('month', orders.created_at)"],
            metrics=[{"metric": "sum(orders.amount)"}],
        )
        functional = await engine.execute(string_form, dry_run=True)
        explicit = await engine.execute(_explicit(), dry_run=True)
        assert functional.sql == explicit.sql

    async def test_transform_axis_and_main_time_dimension_identical(
        self, engine,
    ) -> None:
        """A transform keyed off the TD via ``main_time_dimension``, with a second
        TD present, generates identical SQL from the functional form."""
        functional = await engine.execute(fx.q(
            population="orders",
            dimensions=["date_trunc('month', orders.created_at)", "date_trunc('year', customers.created_at)"],
            main_time_dimension="orders.created_at",
            metrics=[{"metric": "cumsum(sum(orders.amount))", "alias": "cs"}],
        ), dry_run=True)
        explicit = await engine.execute(fx.q(
            population="orders",
            time_dimensions=[
                {"field": "orders.created_at", "granularity": "month"},
                {"field": "customers.created_at", "granularity": "year"},
            ],
            main_time_dimension="orders.created_at",
            metrics=[{"metric": "cumsum(sum(orders.amount))", "alias": "cs"}],
        ), dry_run=True)
        assert functional.sql == explicit.sql

    async def test_whole_periods_only_identical(self, engine) -> None:
        functional = await engine.execute(fx.q(
            population="orders",
            dimensions=["date_trunc('month', orders.created_at)"],
            metrics=[{"metric": "sum(orders.amount)"}],
            whole_periods_only=True,
        ), dry_run=True)
        explicit = await engine.execute(fx.q(
            population="orders",
            time_dimensions=[{"field": "orders.created_at", "granularity": "month"}],
            metrics=[{"metric": "sum(orders.amount)"}],
            whole_periods_only=True,
        ), dry_run=True)
        assert functional.sql == explicit.sql

    async def test_dotted_functional_execution(self, exec_engine: SlayerQueryEngine) -> None:
        functional = await exec_engine.execute(fx.q(
            population="orders",
            dimensions=["date_trunc('month', customers.created_at)"],
            metrics=[{"metric": "sum(orders.amount)"}],
        ))
        explicit = await exec_engine.execute(fx.q(
            population="orders",
            time_dimensions=[
                {"field": "customers.created_at", "granularity": "month"}
            ],
            metrics=[{"metric": "sum(orders.amount)"}],
        ))
        assert functional.columns == explicit.columns
        assert functional.data == explicit.data
        assert functional.columns[0] == "customers.created_at"
