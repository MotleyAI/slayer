"""Ordered transforms over an explicit order and series, executed on SQLite and DuckDB.

Spec: queries/transforms › Ordered transforms take an explicit order and series · A calendar order keeps the
time-axis behaviour · A general order steps over cells · An explicit order is accepted in every transform position.
Seeds: tests/_ordered_transforms_fixtures.py; ``monthly`` (North Jan 10 / Feb 20 / Mar 30, South Jan 5 / Feb 15,
West Feb NULL) from tests/_dev1832_fixtures.py; customer 1's months from the calendar-streak fixtures.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.core.errors import QueryTypeError, TimeAxisError
from slayer.core.models import DatasetMetric
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._consecutive_periods_calendar_fixtures import (
    C1_MONTHS,
    C1_STREAK,
    ORDERS_ROWS,
    calendar_engine,
    month_of,
    orders_query,
)
from tests._dev1737_fixtures import TableSpec
from tests._dev1832_fixtures import gen as monthly_gen, make_exec_engine, month_key, month_td, monthly_q
from tests._ordered_transforms_fixtures import (
    AMOUNT,
    BACKENDS,
    NULL_SIZE_ROW,
    ORDERS,
    PARETO,
    PARETO_OVER,
    PARETO_TOTALS,
    REVENUE,
    SALES,
    SHIPS,
    STREAK,
    STREAK_OF_CELL,
    by_cell,
    by_customer,
    generate,
    num,
    ordered_engine,
    pareto_query,
    sales_dataset,
    size_query,
)

LAG = {("A", 1): None, ("A", 3): 10, ("B", 1): None, ("B", 2): 5, ("B", 3): 15}
LEAD = {("A", 1): 30, ("A", 3): None, ("B", 1): 15, ("B", 2): 25, ("B", 3): None}
#: Running total over the whole result, cells in (size, store) order.
WHOLE_RESULT = {("A", 1): 10, ("B", 1): 15, ("B", 2): 30, ("A", 3): 60, ("B", 3): 85}
DESCENDING = {("A", 3): 30, ("A", 1): 40, ("B", 3): 25, ("B", 2): 40, ("B", 1): 45}
MONTHLY_CELLS = [("North", "2024-01"), ("South", "2024-01"), ("North", "2024-02"), ("South", "2024-02"),
                 ("West", "2024-02"), ("North", "2024-03")]
CELL_AMOUNT = "sum(sales.amount, partition_by=[sales.store, sales.size])"
M_AMOUNT = "sum(monthly.amount)"
CALENDAR_STEPPED = {
    "change": f"change({M_AMOUNT}, partition_by=[])",
    "change_pct": f"change_pct({M_AMOUNT}, partition_by=[])",
    "time_shift": f"time_shift({M_AMOUNT}, -1, partition_by=[])",
    "consecutive_periods": f"consecutive_periods({M_AMOUNT} > 0, partition_by=[])",
}


@pytest.fixture(params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with ordered_engine(request.param) as eng:
        yield eng


@pytest.fixture(params=BACKENDS)
async def null_size_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    sales = TableSpec(name=SALES.name, columns=SALES.columns, rows=[*SALES.rows, NULL_SIZE_ROW])
    async with ordered_engine(request.param, tables=(sales, ORDERS, SHIPS)) as eng:
        yield eng


@pytest.fixture(params=BACKENDS)
async def monthly_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async for eng in make_exec_engine(request):
        yield eng


@pytest.fixture(params=BACKENDS)
async def customer_engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with calendar_engine(request.param, ORDERS_ROWS) as eng:
        yield eng


def monthly_query(*metrics: str) -> SlayerQuery:
    return monthly_q(dimensions=["monthly.region"], time_dimensions=month_td("monthly"),
                     metrics=[{"metric": m, "alias": f"v{i}"} for i, m in enumerate(metrics)])


def by_region_month(resp: SlayerResponse, value: str = "v0") -> dict[tuple[str, str], Any]:
    got = {(r["monthly.region"], month_key(r["monthly.ordered_at"])): num(r[value]) for r in resp.data}
    assert len(got) == len(resp.data), resp.data
    return got


def in_cell_order(values: dict[tuple[str, str], Any]) -> list[Any]:
    assert set(values) == set(MONTHLY_CELLS), values
    return [values[cell] for cell in MONTHLY_CELLS]


def ships_query(metric: str, **extra: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({
        "population": "ships",
        "time_dimensions": [{"field": "ships.created_at", "granularity": "month"},
                            {"field": "ships.shipped_at", "granularity": "month"}],
        "metrics": [{"metric": metric, "alias": "v0"}], **extra})


def by_ship_months(resp: SlayerResponse) -> dict[tuple[str, str], Any]:
    return {(month_key(r["ships.created_at"]), month_key(r["ships.shipped_at"])): num(r["v0"]) for r in resp.data}


async def refusal(query: SlayerQuery) -> str:
    """The message of the typed plan-time refusal of ``query``."""
    with pytest.raises(QueryTypeError) as info:
        await generate(query)
    return str(info.value)


class TestOrderAndSeries:
    async def test_running_total_along_a_dimension_per_other_dimension(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(f"cumsum({AMOUNT}, order_by=sales.size)"))
        assert by_cell(resp) == {("A", 1): 10, ("A", 3): 40, ("B", 1): 5, ("B", 2): 20, ("B", 3): 45}

    async def test_pareto_running_total_over_a_measure_based_order(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(pareto_query(PARETO, PARETO_OVER))
        assert by_customer(resp) == PARETO_TOTALS
        assert by_customer(resp, "v1") == PARETO_TOTALS

    async def test_a_written_tie_break_takes_precedence(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(pareto_query(
            f"cumsum({REVENUE}, order_by=[{REVENUE} DESC, orders.customer_id DESC], partition_by=[])"))
        assert by_customer(resp) == {1: 350, 4: 420, 2: 490, 3: 520}

    @pytest.mark.parametrize("order", ["sales.size", "[sales.size, sales.store]"])
    async def test_an_empty_partition_runs_over_the_whole_result(self, engine: SlayerQueryEngine, order: str) -> None:
        resp = await engine.execute(size_query(f"cumsum({AMOUNT}, order_by={order}, partition_by=[])"))
        assert by_cell(resp) == WHOLE_RESULT

    @pytest.mark.parametrize("dimensions", [("sales.store", "sales.size"), ("sales.size", "sales.store")])
    async def test_implicit_keys_do_not_depend_on_the_dimension_listing(
        self, engine: SlayerQueryEngine, dimensions: tuple[str, str],
    ) -> None:
        resp = await engine.execute(size_query(
            f"cumsum({AMOUNT}, order_by=count(sales.*), partition_by=[])", dimensions=dimensions))
        assert by_cell(resp) == WHOLE_RESULT

    async def test_a_written_partition_coarser_than_a_dimension(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"cumsum({AMOUNT}, order_by={AMOUNT} DESC, partition_by=sales.store)"))
        assert by_cell(resp) == DESCENDING

    async def test_a_one_cell_series_is_refused(self) -> None:
        message = await refusal(pareto_query(f"cumsum({REVENUE}, order_by={REVENUE} DESC)"))
        assert "cumsum" in message
        assert "partition_by" in message

    async def test_a_key_the_operand_grain_does_not_determine_is_refused(self) -> None:
        message = await refusal(size_query(f"cumsum({AMOUNT}, order_by=sales.size)", dimensions=["sales.store"]))
        assert "sales.size" in message
        assert "dimension" in message

    async def test_a_partition_key_the_operand_grain_does_not_determine_is_refused(self) -> None:
        message = await refusal(size_query(
            f"cumsum({AMOUNT}, order_by={AMOUNT} DESC, partition_by=sales.size)", dimensions=["sales.store"]))
        assert "sales.size" in message
        assert "dimension" in message

    async def test_omitted_and_empty_partitions_differ(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"lag({AMOUNT}, order_by=sales.size)", f"lag({AMOUNT}, order_by=sales.size, partition_by=[])"))
        assert by_cell(resp) == LAG
        assert by_cell(resp, "v1") == {("A", 1): None, ("B", 1): 10, ("B", 2): 5, ("A", 3): 15, ("B", 3): 30}

    @pytest.mark.parametrize("metric", [
        f"rank({AMOUNT}, direction='desc', order_by=sales.size)",
        "sum(sales.amount, order_by=sales.size)",
    ])
    async def test_the_rank_family_and_aggregations_refuse_order_by(self, metric: str) -> None:
        query = size_query(metric)
        with pytest.raises(ValueError, match="order_by"):
            await generate(query)


class TestCalendarOrder:
    @pytest.mark.parametrize("transform", [
        "change({x}{order})", "time_shift({x}, -1, 'month'{order})", "cumsum({x}{order})",
    ])
    async def test_naming_the_time_dimension_changes_nothing(
        self, monthly_engine: SlayerQueryEngine, transform: str,
    ) -> None:
        resp = await monthly_engine.execute(monthly_query(
            transform.format(x=M_AMOUNT, order=", order_by=monthly.ordered_at"),
            transform.format(x=M_AMOUNT, order="")))
        assert by_region_month(resp) == by_region_month(resp, "v1")
        assert by_region_month(resp, "v1")[("North", "2024-02")] is not None

    @pytest.mark.parametrize("transform", [
        "change({x}{series})", "time_shift({x}, -1, 'month'{series})", "cumsum({x}{series})",
    ])
    async def test_writing_the_default_series_changes_nothing(
        self, monthly_engine: SlayerQueryEngine, transform: str,
    ) -> None:
        resp = await monthly_engine.execute(monthly_query(
            transform.format(x=M_AMOUNT, series=", order_by=monthly.ordered_at, partition_by=monthly.region"),
            transform.format(x=M_AMOUNT, series="")))
        assert by_region_month(resp) == by_region_month(resp, "v1")
        assert by_region_month(resp, "v1")[("North", "2024-02")] is not None

    async def test_naming_the_time_dimension_keeps_the_calendar_streak(
        self, customer_engine: SlayerQueryEngine,
    ) -> None:
        resp = await customer_engine.execute(orders_query(
            expression="consecutive_periods(sum(orders.amount) > 100, order_by=orders.order_date)"))
        got = {month_of(r["orders.order_date"]): int(r["v"]) for r in resp.data}
        assert got == dict(zip(C1_MONTHS, C1_STREAK))

    async def test_a_descending_time_key_reverses_the_calendar_steps(self, monthly_engine: SlayerQueryEngine) -> None:
        resp = await monthly_engine.execute(monthly_query(
            f"cumsum({M_AMOUNT}, order_by=monthly.ordered_at DESC)",
            f"change({M_AMOUNT}, order_by=monthly.ordered_at DESC)"))
        running, change = by_region_month(resp), by_region_month(resp, "v1")
        assert {k: v for k, v in running.items() if k[0] != "West"} == {
            ("North", "2024-03"): 30, ("North", "2024-02"): 50, ("North", "2024-01"): 60,
            ("South", "2024-02"): 15, ("South", "2024-01"): 20}
        assert change == {
            ("North", "2024-01"): -10, ("North", "2024-02"): -10, ("North", "2024-03"): None,
            ("South", "2024-01"): -10, ("South", "2024-02"): None, ("West", "2024-02"): None}

    async def test_a_descending_time_key_reverses_the_calendar_streak(
        self, customer_engine: SlayerQueryEngine,
    ) -> None:
        resp = await customer_engine.execute(orders_query(
            expression="consecutive_periods(sum(orders.amount) > 100, order_by=orders.order_date DESC)"))
        got = {month_of(r["orders.order_date"]): int(r["v"]) for r in resp.data}
        assert got == dict(zip(C1_MONTHS, [3, 2, 1, 4, 3, 2, 1, 2, 1]))

    async def test_a_descending_time_key_reverses_the_shift(self, monthly_engine: SlayerQueryEngine) -> None:
        resp = await monthly_engine.execute(monthly_query(
            f"time_shift({M_AMOUNT}, -1, order_by=monthly.ordered_at DESC)", f"time_shift({M_AMOUNT}, 1)"))
        assert by_region_month(resp) == by_region_month(resp, "v1")
        assert by_region_month(resp)[("North", "2024-01")] == 20

    async def test_order_by_selects_among_several_time_dimensions(self, engine: SlayerQueryEngine) -> None:
        named = await engine.execute(ships_query("change(sum(ships.rev), order_by=ships.shipped_at)"))
        main = await engine.execute(ships_query("change(sum(ships.rev))", main_time_dimension="ships.shipped_at"))
        # Per created month along shipped months; April follows a missing March, a gap.
        expected = {("2025-01", "2025-02"): None, ("2025-01", "2025-03"): -50,
                    ("2025-02", "2025-02"): None, ("2025-02", "2025-04"): None}
        assert by_ship_months(main) == expected
        assert by_ship_months(named) == expected

    async def test_several_time_dimensions_still_need_a_selection(self) -> None:
        query = ships_query("change(sum(ships.rev))")
        with pytest.raises(TimeAxisError, match="main_time_dimension"):
            await generate(query)

    @pytest.mark.parametrize("name", list(CALENDAR_STEPPED))
    async def test_several_cells_per_bucket_refuse_the_calendar_stepped_transforms(self, name: str) -> None:
        query = monthly_query(CALENDAR_STEPPED[name])
        with pytest.raises(QueryTypeError) as info:
            await monthly_gen(query)
        message = str(info.value)
        assert name in message
        assert "partition_by" in message
        assert "order_by" in message

    async def test_several_cells_per_bucket_run_for_the_cell_stepped_transforms(
        self, monthly_engine: SlayerQueryEngine,
    ) -> None:
        resp = await monthly_engine.execute(monthly_query(
            f"cumsum({M_AMOUNT}, partition_by=[])", f"lag({M_AMOUNT}, partition_by=[])"))
        assert in_cell_order(by_region_month(resp)) == [10, 15, 35, 50, 50, 80]
        assert in_cell_order(by_region_month(resp, "v1")) == [None, 10, 5, 20, 15, None]

    async def test_the_second_order_key_remedy_executes_over_cells(self, monthly_engine: SlayerQueryEngine) -> None:
        resp = await monthly_engine.execute(monthly_query(
            f"change({M_AMOUNT}, order_by=[monthly.ordered_at, monthly.region], partition_by=[])"))
        assert in_cell_order(by_region_month(resp)) == [None, -5, 15, -5, None, None]


class TestGeneralOrder:
    async def test_offsets_and_changes_step_over_the_occurring_values(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(*(
            f"{op}({AMOUNT}, order_by=sales.size)" for op in ("lag", "lead", "change", "change_pct"))))
        assert by_cell(resp) == LAG
        assert by_cell(resp, "v1") == LEAD
        assert by_cell(resp, "v2") == {("A", 1): None, ("A", 3): 20, ("B", 1): None, ("B", 2): 10, ("B", 3): 10}
        assert by_cell(resp, "v3") == {("A", 1): None, ("A", 3): 2, ("B", 1): None, ("B", 2): 2, ("B", 3): 0.667}

    async def test_time_shift_is_a_cell_shift(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"time_shift({AMOUNT}, -1, order_by=sales.size)", f"time_shift({AMOUNT}, 1, order_by=sales.size)"))
        assert by_cell(resp) == LAG
        assert by_cell(resp, "v1") == LEAD

    async def test_a_unit_argument_is_refused_on_a_general_order(self) -> None:
        message = await refusal(size_query(f"time_shift({AMOUNT}, -1, 'month', order_by=sales.size)"))
        assert "time_shift" in message
        assert "month" in message

    async def test_a_streak_counts_consecutive_cells(self, engine: SlayerQueryEngine) -> None:
        assert by_cell(await engine.execute(size_query(STREAK))) == STREAK_OF_CELL

    async def test_a_descending_order(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(f"cumsum({AMOUNT}, order_by=sales.size DESC)"))
        assert by_cell(resp) == DESCENDING

    async def test_null_keys_sort_largest_unless_placed(self, null_size_engine: SlayerQueryEngine) -> None:
        resp = await null_size_engine.execute(size_query(
            f"cumsum({AMOUNT}, order_by=sales.size)", f"cumsum({AMOUNT}, order_by=sales.size NULLS FIRST)"))
        store_b = {("B", 1): 5, ("B", 2): 20, ("B", 3): 45}
        assert by_cell(resp) == {("A", 1): 10, ("A", 3): 40, ("A", None): 47, **store_b}
        assert by_cell(resp, "v1") == {("A", None): 7, ("A", 1): 17, ("A", 3): 47, **store_b}

    async def test_a_filter_on_the_order_key_has_no_moved_frame(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"cumsum({AMOUNT}, order_by=sales.size)", f"lag({AMOUNT}, order_by=sales.size)",
            filters=["sales.size > 1"]))
        assert by_cell(resp) == {("A", 3): 30, ("B", 2): 15, ("B", 3): 40}
        assert by_cell(resp, "v1") == {("A", 3): None, ("B", 2): None, ("B", 3): 15}

    async def test_a_measure_filter_does_not_change_a_surviving_cell(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(pareto_query(PARETO, filters=[f"{REVENUE} < 100"]))
        assert by_customer(resp) == {2: 420, 4: 490, 3: 520}

    async def test_an_extraction_dimension_written_as_an_order_key(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": [{"field": "month(created_at)", "alias": "m"}],
            "metrics": [{"metric": "cumsum(sum(amount), order_by=month(created_at))", "alias": "v0"}]}))
        assert {int(r["m"]): num(r["v0"]) for r in resp.data} == {1: 350, 2: 380, 3: 520}


class TestPositions:
    async def test_as_a_filter(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(pareto_query(REVENUE, filters=[f"{PARETO} <= 420"]))
        assert by_customer(resp) == {1: 350, 2: 70}

    async def test_as_an_order_key(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(pareto_query(REVENUE, order=[{"field": PARETO, "direction": "desc"}]))
        assert [int(r["orders.customer_id"]) for r in resp.data] == [3, 4, 2, 1]

    async def test_as_an_aggregation_source(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"max(cumsum({CELL_AMOUNT}, order_by=sales.size))",
            dimensions=["sales.store"]))
        assert {r["sales.store"]: num(r["v0"]) for r in resp.data} == {"A": 40, "B": 45}

    async def test_as_an_aggregation_parameter(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"weighted_avg({CELL_AMOUNT}, weight=cumsum({CELL_AMOUNT}, order_by=sales.size))",
            dimensions=["sales.store"]))
        # A: (10·10 + 30·40) / 50; B: (5·5 + 15·20 + 25·45) / 70.
        assert {r["sales.store"]: num(r["v0"]) for r in resp.data} == {"A": 26, "B": 20.714}

    async def test_in_dimension_position_at_an_explicit_grain(self, engine: SlayerQueryEngine) -> None:
        band = f"CASE WHEN cumsum({CELL_AMOUNT}, order_by=sales.size) > 20 THEN 1 ELSE 0 END"
        resp = await engine.execute(size_query(AMOUNT, dimensions=["sales.store", {"field": band, "alias": "d"}]))
        got = {(r["sales.store"], int(r["d"])): num(r["v0"]) for r in resp.data}
        assert got == {("A", 0): 10, ("A", 1): 30, ("B", 0): 20, ("B", 1): 25}

    async def test_nested_in_another_ordered_transform(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"lag(cumsum({AMOUNT}, order_by=sales.size), order_by=sales.size)"))
        assert by_cell(resp) == {("A", 1): None, ("A", 3): 10, ("B", 1): None, ("B", 2): 5, ("B", 3): 20}

    async def test_over_a_mixed_grain_operand(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(size_query(
            f"cumsum({AMOUNT} / sum(sales.amount, partition_by=sales.store), order_by=sales.size)"))
        assert by_cell(resp) == {("A", 1): 0.25, ("A", 3): 1, ("B", 1): 0.111, ("B", 2): 0.444, ("B", 3): 1}

    @pytest.mark.parametrize("door", ["engine", "storage"])
    async def test_a_stored_metric_with_an_explicit_order(self, engine: SlayerQueryEngine, door: str) -> None:
        sales = sales_dataset(metrics=[DatasetMetric(
            name="running_by_size", expression="cumsum(sum(amount), order_by=size DESC NULLS LAST)")])
        if door == "engine":
            await engine.save_dataset(sales)
        else:
            await engine.storage.save_dataset(sales)
        saved = await engine.storage.get_dataset("sales", data_source="test")
        assert saved is not None
        assert [m.name for m in saved.metrics] == ["running_by_size"]
        assert "DESC NULLS LAST" in str(saved.metrics[0].expression)
        assert by_cell(await engine.execute(size_query("sales.running_by_size"))) == DESCENDING


def running_total_query(dimension: str) -> SlayerQuery:
    return SlayerQuery.model_validate({
        "population": "orders", "dimensions": [dimension],
        "metrics": [{"metric": "cumsum(sum(amount))", "alias": "v0"}]})


class TestNoTimeDimensionRemedy:
    async def test_an_extraction_still_names_its_date_trunc_remedy(self) -> None:
        query = running_total_query("month(created_at)")
        with pytest.raises(TimeAxisError) as info:
            await generate(query)
        assert "date_trunc('month', created_at)" in str(info.value)
        assert "order_by=" in str(info.value)

    async def test_an_order_key_with_no_order_of_its_own_is_refused(self) -> None:
        query = pareto_query(f"cumsum({REVENUE}, order_by=change({REVENUE}), partition_by=[])")
        with pytest.raises(TimeAxisError, match="change"):
            await generate(query)

    async def test_no_extraction_names_no_date_trunc_remedy(self) -> None:
        query = running_total_query("orders.customer_id")
        with pytest.raises(TimeAxisError) as info:
            await generate(query)
        assert "date_trunc" not in str(info.value)
        assert "order_by=" in str(info.value)
