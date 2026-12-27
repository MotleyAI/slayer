"""Integration tests — end-to-end queries against a real SQLite database.

Run with: pytest tests/integration/test_integration.py -m integration
"""

import math
import math as _math
import os
import re
import statistics
import tempfile

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import AmbiguousRelationshipPathError, UnknownReferenceError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    SlayerDataset,
)
from slayer.core.query import (
    DatasetExtension,
    OrderItem,
    QueryDimension,
    QueryMetric,
    SlayerQuery,
    TimeDimension,
)
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.engine.profiling import refresh_all_table_backed_sampled
from slayer.search.service import handle_edit_refresh
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.search.service import SearchService
from slayer.database import engine_factory
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from slayer.storage.base import StorageBackend
from typing import Any

pytestmark = pytest.mark.integration


@pytest.fixture
async def integration_env(tmp_path) -> SlayerQueryEngine:
    """Create a real SQLite database with test data, configure storage, datasets, and engine."""

    # -- SQLite database --
    db_path = tmp_path / "test.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()

        cur.execute(
            """
            CREATE TABLE customers (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                region TEXT NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY,
                status TEXT NOT NULL,
                amount REAL NOT NULL,
                customer_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                FOREIGN KEY (customer_id) REFERENCES customers(id)
            )
            """
        )

        customers = [
            (1, "Alice", "US"),
            (2, "Bob", "EU"),
            (3, "Charlie", "US"),
        ]
        cur.executemany("INSERT INTO customers VALUES (?, ?, ?)", customers)

        orders = [
            (1, "completed", 100.0, 1, "2025-01-15"),
            (2, "completed", 200.0, 2, "2025-01-20"),
            (3, "pending", 50.0, 1, "2025-02-10"),
            (4, "cancelled", 75.0, 3, "2025-02-15"),
            (5, "completed", 300.0, 2, "2025-03-05"),
            (6, "pending", 25.0, 3, "2025-03-20"),
        ]
        cur.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", orders)


    # -- YAML storage --
    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))

    # -- Datasource config --
    datasource = DatasourceConfig(
        name="test_sqlite",
        type="sqlite",
        database=str(db_path),
    )
    await storage.save_datasource(datasource)

    # -- Orders dataset --
    orders_model = SlayerDataset(
        name="orders",
        source="orders",
        data_source="test_sqlite",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),

            DatasetField(name="total_amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="latest_amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    await storage.save_dataset(orders_model)

    # -- Customers dataset --
    customers_model = SlayerDataset(
        name="customers",
        source="customers",
        data_source="test_sqlite",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),

        ], primary_key=['id'],
    )
    await storage.save_dataset(customers_model)

    engine = SlayerQueryEngine(storage=storage)
    return engine


async def test_count_query(integration_env):
    """Count all orders."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
    )
    response = await engine.execute(query)

    assert isinstance(response, SlayerResponse)
    assert response.row_count == 1
    assert response.data[0]["orders._count"] == 6


async def test_sum_measure(integration_env):
    """Sum of order amounts."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(750.0)


async def test_functional_aggregation(integration_env):
    func = await integration_env.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
    ))
    assert func.data[0]["orders.total_amount_sum"] == pytest.approx(750.0)


async def test_functional_star_count(integration_env):
    func = await integration_env.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
    ))
    assert func.data[0]["orders._count"] == 6


async def test_expression_aggregation_executes(integration_env):
    """sum(amount + amount) aggregates the row-level expression."""
    engine = integration_env

    response = await engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="sum(orders.amount + orders.amount)")],
    ))

    assert response.row_count == 1
    assert response.data[0]["orders.amount_amount_sum"] == pytest.approx(1500.0)


async def test_dimensions_groupby(integration_env):
    """Count orders grouped by status."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        dimensions=[QueryDimension(field="orders.status")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    rows_by_status = {row["orders.status"]: row["orders._count"] for row in response.data}
    assert rows_by_status["completed"] == 3
    assert rows_by_status["pending"] == 2
    assert rows_by_status["cancelled"] == 1


async def test_filter_equals(integration_env):
    """Filter orders where status = 'completed'."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["orders.status == 'completed'"],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders._count"] == 3


async def test_filter_gt(integration_env):
    """Filter orders where amount > 50."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["orders.amount > 50"],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    # Orders with amount > 50: 100, 200, 75, 300 = 4
    assert response.data[0]["orders._count"] == 4


async def test_filter_in_tuple(integration_env):
    """``IN`` filter with literal-tuple RHS.

    Smoke test for the typed-pipeline ``InKey`` render path against a
    real SQLite engine. Orders with status in ('completed', 'pending')
    matches 5 of 6 rows (everything except the single cancelled one).
    """
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["orders.status in ('completed', 'pending')"],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders._count"] == 5


async def test_filter_not_in_tuple(integration_env):
    """``NOT IN`` filter with literal-tuple RHS.

    Inverse smoke test: status NOT IN ('cancelled') matches the same 5
    rows.
    """
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["orders.status not in ('cancelled',)"],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders._count"] == 5


async def test_order_by(integration_env):
    """Order results by count descending."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        dimensions=[QueryDimension(field="orders.status")],
        order=[
            OrderItem(field="count(orders.*)", direction="desc"),
        ],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    counts = [row["orders._count"] for row in response.data]
    assert counts == sorted(counts, reverse=True)
    # completed=3 is the highest count
    assert response.data[0]["orders.status"] == "completed"


async def test_limit(integration_env):
    """Limit results to 2 rows."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        dimensions=[QueryDimension(field="orders.status")],
        order=[
            OrderItem(field="count(orders.*)", direction="desc"),
        ],
        limit=2,
    )
    response = await engine.execute(query)

    assert response.row_count == 2


async def test_multiple_measures(integration_env):
    """Count and sum in the same query."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="sum(orders.total_amount)"),
        ],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders._count"] == 6
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(750.0)



async def test_cumsum_change_identity(integration_env: SlayerQueryEngine):
    """Mathematical identity: cumsum(change(x)) == x - x[0] for all rows after the first."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="cumsum(change(count(orders.*)))", alias="cumsum_change"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # 3 months of data: Jan(2), Feb(2), Mar(2)
    assert response.row_count == 3
    assert "cumsum_change" in response.columns

    # First row: change is NULL (no previous period), cumsum(NULL) = NULL
    assert response.data[0]["cumsum_change"] is None

    # Remaining rows: cumsum(change(x)) == x - x[0]
    first_count = response.data[0]["orders._count"]
    for row in response.data[1:]:
        assert row["cumsum_change"] == row["orders._count"] - first_count


async def test_nested_cumsum_of_cumsum(integration_env):
    """Nested transforms: cumsum(cumsum(x)) should produce monotonically increasing values."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="cumsum(count(orders.*))", alias="cs"),
            QueryMetric(metric="cumsum(cumsum(count(orders.*)))", alias="cs_cs"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    # cumsum(cumsum) should be non-decreasing
    vals = [r["cs_cs"] for r in response.data]
    assert all(a <= b for a, b in zip(vals, vals[1:]))
    # For constant counts (2,2,2): cumsum = (2,4,6), cumsum(cumsum) = (2,6,12)
    assert vals == [2, 6, 12]


async def test_consecutive_periods_counts_trailing_true_run(integration_env):
    """consecutive_periods returns the current trailing run length at the query grain."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="consecutive_periods(sum(orders.total_amount) > 200)", alias="positive_run"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    # Monthly totals are Jan=300 (true), Feb=125 (false), Mar=325 (true).
    assert [r["positive_run"] for r in response.data] == [1, 0, 1]


async def test_consecutive_periods_with_non_boolean_argument(integration_env):
    """consecutive_periods on a non-boolean argument treats NULL/0 as false.

    The CTE wraps the argument in `IS NOT NULL AND <> 0` so behaviour is
    portable across dialects rather than relying on each engine's
    truthiness coercion in CASE WHEN.
    """
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="consecutive_periods(sum(orders.total_amount))", alias="any_revenue_run"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    # Every month has nonzero revenue (Jan=300, Feb=125, Mar=325) so the run
    # is monotonically increasing with no resets.
    assert [r["any_revenue_run"] for r in response.data] == [1, 2, 3]


async def test_consecutive_periods_partitions_by_dimension(integration_env):
    """Runs reset independently for each non-time dimension."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="consecutive_periods(count(orders.*) > 0)", alias="status_run"),
        ],
        order=[
            OrderItem(field="orders.status", direction="asc"),
            OrderItem(field="orders.created_at", direction="asc"),
        ],
    )
    response = await engine.execute(query)

    by_status = {}
    for row in response.data:
        by_status.setdefault(row["orders.status"], []).append(row["status_run"])

    # completed: 2025-01 and 2025-03; the empty February breaks the run.
    assert by_status["completed"] == [1, 1]
    assert by_status["pending"] == [1, 2]
    assert by_status["cancelled"] == [1]


async def test_consecutive_periods_comparison_is_selectable(integration_env):
    """The integer streak result composes with normal comparison syntax."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="consecutive_periods(sum(orders.total_amount) > 0) >= 2", alias="has_two_month_run"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert [bool(r["has_two_month_run"]) for r in response.data] == [False, True, True]


async def test_consecutive_periods_comparison_is_filterable(integration_env):
    """Inline consecutive_periods comparisons can be used as post-filters."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        filters=["consecutive_periods(sum(orders.total_amount) > 0) >= 2"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 2
    assert [r["orders.created_at"] for r in response.data] == ["2025-02-01 00:00:00", "2025-03-01 00:00:00"]


async def test_arithmetic_expression(integration_env):
    """Arithmetic field: total_amount / count = average."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="sum(orders.total_amount) / count(orders.*)", alias="avg_amount"),
        ],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders._count"] == 6
    assert response.data[0]["avg_amount"] == pytest.approx(125.0)


async def test_time_shift_default_granularity_calendar(integration_env):
    """time_shift(x, n) without granularity → calendar self-join at the query's time grain.

    Filtering to completed orders leaves a gap: Jan(300) and Mar(300), no
    completed orders in Feb. Calendar shifting matches on the actual month,
    so the gap yields NULLs where row-based LAG/LEAD would return the
    adjacent row's value — and reaches across the gap where LAG(2) on a
    two-row result would fall off the edge.
    """
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), -1)", alias="prev"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), -2)", alias="prev2"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), 1)", alias="next"),
        ],
        filters=["orders.status == 'completed'"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # 2 months with completed orders: Jan(300), Mar(300) — Feb is a gap
    assert response.row_count == 2

    # Calendar backward shift: Mar - 1 month = Feb, which has no data → NULL
    # (row-based LAG(1) would have returned Jan's 300)
    assert response.data[0]["prev"] is None  # Jan - 1 = Dec, no data
    assert response.data[1]["prev"] is None  # Mar - 1 = Feb, gap

    # Calendar shift reaches across the gap: Mar - 2 months = Jan → 300
    # (row-based LAG(2) on a two-row result would have returned NULL)
    assert response.data[1]["prev2"] == pytest.approx(300.0)

    # Calendar forward shift: Jan + 1 month = Feb, gap → NULL
    # (row-based LEAD(1) would have returned Mar's 300)
    assert response.data[0]["next"] is None
    assert response.data[1]["next"] is None  # Mar + 1 = Apr, no data


async def test_time_shift_calendar_based(integration_env):
    """time_shift(x, -1, 'month') with granularity → calendar-based self-join."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), -1, 'month')", alias="prev_month"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # 3 months: Jan(300), Feb(125), Mar(325)
    assert response.row_count == 3

    # Calendar-based: Jan has no previous month in data → NULL
    assert response.data[0]["prev_month"] is None
    # Feb's previous month is Jan
    assert response.data[1]["prev_month"] == pytest.approx(300.0)
    # Mar's previous month is Feb
    assert response.data[2]["prev_month"] == pytest.approx(125.0)


async def test_multiple_time_shifts_in_one_query(integration_env):
    """Two arithmetic-wrapped time_shifts in one query.

    Used to fail outright with a duplicate-CTE error; the offsets are kept
    distinct here (-1 vs -2) so a regression that re-collapses them onto one
    shared CTE shows up as wrong values rather than just a parser error.
    """
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(
                metric="sum(orders.total_amount) - time_shift(sum(orders.total_amount), -1, 'month')",
                alias="growth_1m",
            ),
            QueryMetric(
                metric="sum(orders.total_amount) - time_shift(sum(orders.total_amount), -2, 'month')",
                alias="growth_2m",
            ),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # 3 months: Jan(300), Feb(125), Mar(325)
    assert response.row_count == 3

    # No month two back from Jan/Feb, and none one back from Jan → NULL
    assert response.data[0]["growth_1m"] is None
    assert response.data[0]["growth_2m"] is None
    assert response.data[1]["growth_2m"] is None

    # Feb vs Jan
    assert response.data[1]["growth_1m"] == pytest.approx(125.0 - 300.0)
    # Mar vs Feb (-1) and Mar vs Jan (-2) must differ — same-CTE collapse
    # would make both read the -1 shift.
    assert response.data[2]["growth_1m"] == pytest.approx(325.0 - 125.0)
    assert response.data[2]["growth_2m"] == pytest.approx(325.0 - 300.0)


async def test_time_shift_with_date_range(integration_env):
    """time_shift with date_range should fetch shifted data from outside the filtered range."""
    engine = integration_env

    # Query only March, but ask for previous month's value (February)
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
            date_range=["2025-03-01", "2025-03-31"],
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), -1, 'month')", alias="prev_month"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # Only March in the result (date filter)
    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(325.0)
    # Previous month (February) should be fetched from the DB, not NULL
    assert response.data[0]["prev_month"] == pytest.approx(125.0)


async def test_change_with_date_range(integration_env):
    """change() with date_range should fetch previous period from outside the filtered range."""
    engine = integration_env

    # Query only March, change should compare to February
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
            date_range=["2025-03-01", "2025-03-31"],
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="change(sum(orders.total_amount))", alias="amount_change"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    # March(325) - February(125) = 200
    assert response.data[0]["amount_change"] == pytest.approx(200.0)


async def test_change_pct_with_date_range(integration_env):
    """change_pct() with date_range should compute correct percentage from shifted data."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
            date_range=["2025-03-01", "2025-03-31"],
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="change_pct(sum(orders.total_amount))", alias="pct"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    # (325 - 125) / 125 = 1.6
    assert response.data[0]["pct"] == pytest.approx(1.6)


async def test_multiple_date_range_shifts(integration_env):
    """Multiple self-join transforms with different offsets should each get correct shifted data."""
    engine = integration_env

    # Query Feb only, ask for both previous (Jan) and next (Mar) month
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
            date_range=["2025-02-01", "2025-02-28"],
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), -1, 'month')", alias="prev"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), 1, 'month')", alias="next"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(125.0)
    # Jan = 300
    assert response.data[0]["prev"] == pytest.approx(300.0)
    # Mar = 325
    assert response.data[0]["next"] == pytest.approx(325.0)


async def test_forward_row_shift_with_date_range(integration_env):
    """time_shift(x, 1) (forward, row-based) with date_range should fetch the next period."""
    engine = integration_env

    # Query Feb only, ask for the next period's value (March)
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
            date_range=["2025-02-01", "2025-02-28"],
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="time_shift(sum(orders.total_amount), 1)", alias="next_period"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(125.0)
    # Next period (March) should be fetched from DB = 325
    assert response.data[0]["next_period"] == pytest.approx(325.0)


async def test_post_filter_on_change(integration_env):
    """Filter on a computed field (change) should only return matching rows."""
    engine = integration_env

    # 3 months: Jan(300), Feb(125), Mar(325)
    # change values: Jan=NULL, Feb=125-300=-175, Mar=325-125=200
    # Filter: change < 0 → only February
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="change(sum(orders.total_amount))", alias="amount_change"),
        ],
        filters=["amount_change < 0"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # Only February should remain (change = -175)
    assert response.row_count == 1
    assert response.data[0]["amount_change"] == pytest.approx(-175.0)
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(125.0)


async def test_post_filter_with_base_filter(integration_env):
    """Post-filter and base filter should both be applied correctly."""
    engine = integration_env

    # Without base filter: Jan(300), Feb(125), Mar(325)
    # change: Jan=NULL, Feb=-175, Mar=200
    # Post-filter: amount_change > 0 → only March
    # Base filter: status != 'cancelled' → excludes order 4 (cancelled, 75, Feb)
    # Without cancelled: Jan(300), Feb(50), Mar(325)
    # change: Jan=NULL, Feb=50-300=-250, Mar=325-50=275
    # Post-filter: amount_change > 0 → only March
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="change(sum(orders.total_amount))", alias="amount_change"),
        ],
        filters=["orders.status != 'cancelled'", "amount_change > 0"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # Only March (non-cancelled=325, change=275)
    assert response.row_count == 1
    assert response.data[0]["amount_change"] == pytest.approx(275.0)


async def test_inline_transform_filter(integration_env):
    """Transform expressions can be used directly in filters (auto-extracted as hidden fields)."""
    engine = integration_env

    # 3 months: Jan(300), Feb(125), Mar(325)
    # change: Jan=NULL, Feb=-175, Mar=200
    # Filter: change(total_amount) < 0 → only February
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        filters=["change(sum(orders.total_amount)) < 0"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(125.0)


async def test_inline_last_change_filter(integration_env):
    """last(change(x)) in filter: keep rows only if the most recent period's change matches."""
    engine = integration_env

    # 3 months: Jan(300), Feb(125), Mar(325)
    # change: Jan=NULL, Feb=-175, Mar=200
    # last(change) = 200 (March's change, broadcast to all rows)
    # Filter: last(change(total_amount)) > 0 → all rows pass (200 > 0)
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        filters=["last(change(sum(orders.total_amount))) > 0"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # last(change) = 200 > 0, so all 3 rows pass
    assert response.row_count == 3

    # Now filter for < 0 → no rows pass (last change is 200)
    query2 = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        filters=["last(change(sum(orders.total_amount))) < 0"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response2 = await engine.execute(query2)
    assert response2.row_count == 0


async def test_arithmetic_transform_filter(integration_env):
    """Arithmetic expressions with transforms in filters: change(x) / x > threshold."""
    engine = integration_env

    # 3 months: Jan(300), Feb(125), Mar(325)
    # change: Jan=NULL, Feb=-175, Mar=200
    # change / total_amount: Jan=NULL, Feb=-175/125=-1.4, Mar=200/325≈0.615
    # Filter: change(total_amount) / total_amount > 0 → only March
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        filters=["change(sum(orders.total_amount)) / sum(orders.total_amount) > 0"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # Only March passes (positive change ratio)
    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(325.0)


async def test_transform_on_filter_rhs(integration_env):
    """Transform expressions work on the RHS of filters too."""
    engine = integration_env

    # 3 months: Jan(300), Feb(125), Mar(325)
    # time_shift(total_amount, -1): Jan=NULL, Feb=300, Mar=125
    # Filter: total_amount > time_shift(total_amount, -1) → months where value increased
    # Jan: 300 > NULL → NULL (filtered out), Feb: 125 > 300 → false, Mar: 325 > 125 → true
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        filters=["sum(orders.total_amount) > time_shift(sum(orders.total_amount), -1)"],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # Only March (325 > 125)
    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(325.0)


async def test_last_measure_type(integration_env):
    """A metric with type=last should return the most recent time bucket's value."""
    engine = integration_env

    # 3 months: Jan(300), Feb(125), Mar(325)
    # latest_amount has type=last, so querying it as a bare metric
    # should auto-wrap with last() and return Mar's value (325) for all rows
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="last(orders.latest_amount)"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    # type=last returns the latest record's value within each month:
    # Jan: orders on 15th(100) and 20th(200) → latest = 200
    # Feb: orders on 10th(50) and 15th(75) → latest = 75
    # Mar: orders on 5th(300) and 20th(25) → latest = 25
    assert response.data[0]["orders.latest_amount_last"] == pytest.approx(200.0)
    assert response.data[1]["orders.latest_amount_last"] == pytest.approx(75.0)
    assert response.data[2]["orders.latest_amount_last"] == pytest.approx(25.0)


async def test_last_function(integration_env):
    """last() function should broadcast the most recent time bucket's value to all rows."""
    engine = integration_env

    # 3 months: Jan(300), Feb(125), Mar(325)
    # last(total_amount) = March's total (325) broadcast to all rows
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="last(sum(orders.total_amount))", alias="latest"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    # last() broadcasts the most recent bucket's value to ALL rows
    latest_vals = [r["latest"] for r in response.data]
    assert len(set(latest_vals)) == 1  # Same value everywhere
    assert latest_vals[0] == pytest.approx(325.0)  # March's SUM


async def test_having_filter(integration_env):
    """Filters on metrics should use HAVING with the aggregate expression."""
    engine = integration_env

    # Group by status: completed(3 orders), pending(2), cancelled(1)
    # Filter: _count > 1 → only completed and pending
    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["count(orders.*) > 1"],
        order=[OrderItem(field="count(orders.*)", direction="desc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 2
    assert response.data[0]["orders.status"] == "completed"
    assert response.data[0]["orders._count"] == 3
    assert response.data[1]["orders.status"] == "pending"
    assert response.data[1]["orders._count"] == 2


async def test_having_filter_with_sum(integration_env):
    """HAVING on a SUM metric should use the SUM() expression."""
    engine = integration_env

    # Group by status: completed(100+200+300=600), pending(50+25=75), cancelled(75)
    # Filter: total_amount_sum > 100 → only completed
    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        filters=["sum(orders.total_amount) > 100"],
        order=[OrderItem(field="sum(orders.total_amount)", direction="desc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 1
    assert response.data[0]["orders.status"] == "completed"
    assert response.data[0]["orders.total_amount_sum"] == pytest.approx(600.0)


async def test_filter_mixing_measure_and_row_conjuncts_splits(integration_env):
    """A top-level AND splits: the row conjunct masks before aggregation, the
    metric conjunct prunes result cells."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["count(orders.*) > 1 and orders.status == 'completed'"],
    )
    response = await engine.execute(query)

    # Completed orders: Jan x2, Mar x1 — only January's count survives > 1.
    assert response.row_count == 1
    assert response.data[0]["orders._count"] == 2


# ---------------------------------------------------------------------------
# type=last with joined time dimensions
# ---------------------------------------------------------------------------

@pytest.fixture
async def joined_time_env(tmp_path):
    """Schema: order_items → orders (with created_at) → stores (with opened_at).

    Tests that type=last resolves through relationship paths correctly.
    """
    db_path = tmp_path / "test.db"
    with transaction(str(db_path)) as conn:
        conn.execute("CREATE TABLE stores (id INTEGER PRIMARY KEY, name TEXT, opened_at TEXT)")
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, store_id INTEGER, amount REAL, created_at TEXT)")
        conn.execute("CREATE TABLE order_items (id INTEGER PRIMARY KEY, order_id INTEGER, qty INTEGER)")
        conn.executemany("INSERT INTO stores VALUES (?, ?, ?)", [
            (1, "Downtown", "2020-01-01"), (2, "Uptown", "2021-06-15"),
        ])
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", [
            (1, 1, 100.0, "2025-01-15"), (2, 1, 200.0, "2025-01-20"),
            (3, 2, 50.0, "2025-02-10"), (4, 2, 75.0, "2025-02-15"),
            (5, 1, 300.0, "2025-03-05"), (6, 2, 25.0, "2025-03-20"),
        ])
        conn.executemany("INSERT INTO order_items VALUES (?, ?, ?)", [
            (1, 1, 2), (2, 2, 3), (3, 3, 1),
            (4, 4, 5), (5, 5, 4), (6, 6, 1),
        ])

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(name="db", type="sqlite", database=str(db_path)))

    await storage.save_dataset(SlayerDataset(
        name="stores", source="stores", data_source="db",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="opened_at", expression="opened_at", datatype=DataType.DATETIME),

        ], primary_key=['id'],
    ))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="db",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="store_id", expression="store_id", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),

            DatasetField(name="total_amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="latest_amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="stores", from_columns=["store_id"], to_columns=["id"])],
    ))
    await storage.save_dataset(SlayerDataset(
        name="order_items", source="order_items", data_source="db",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="order_id", expression="order_id", datatype=DataType.FLOAT),
            DatasetField(name="qty", expression="qty", datatype=DataType.FLOAT),

            DatasetField(name="qty_sum", expression="qty", datatype=DataType.FLOAT),
            DatasetField(name="latest_qty", expression="qty", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="orders", from_columns=["order_id"], to_columns=["id"])],
    ))

    return SlayerQueryEngine(storage=storage)


@pytest.mark.integration
async def test_last_with_joined_time_dimension(joined_time_env):
    """type=last resolves correctly when the time dimension is from a joined dataset (single hop)."""
    engine = joined_time_env

    # Query orders with stores.opened_at as time dimension and latest_amount (type=last).
    # The ORDER BY for ROW_NUMBER must reference stores.opened_at, not orders.opened_at.
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="stores.opened_at",
            granularity=TimeGranularity.YEAR,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="last(orders.latest_amount)"),
        ],
        order=[OrderItem(field="stores.opened_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 2  # 2020 and 2021
    # Verify the SQL references stores.opened_at (not orders.opened_at)
    assert "stores" in response.sql
    # latest_amount should reflect the most recent order per store-year group
    assert response.data[0]["orders.latest_amount_last"] is not None
    assert response.data[1]["orders.latest_amount_last"] is not None


@pytest.mark.integration
async def test_last_with_multihop_joined_time_dimension(joined_time_env):
    """type=last resolves correctly through multi-hop relationships (order_items → orders.created_at)."""
    engine = joined_time_env

    # Query order_items with orders.created_at as time dimension and latest_qty (type=last).
    # The ORDER BY for ROW_NUMBER must reference orders.created_at.
    query = SlayerQuery(
        population="order_items",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(order_items.qty_sum)"),
            QueryMetric(metric="last(order_items.latest_qty)"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3  # Jan, Feb, Mar
    # Verify the SQL references orders.created_at
    assert "orders.created_at" in response.sql or "orders" in response.sql
    # latest_qty per month: Jan has items for orders on 15th and 20th,
    # most recent is 20th (order 2, qty=3)
    assert response.data[0]["order_items.latest_qty_last"] == 3  # Jan: order 2 (20th)
    assert response.data[1]["order_items.latest_qty_last"] == 5  # Feb: order 4 (15th)
    assert response.data[2]["order_items.latest_qty_last"] == 1  # Mar: order 6 (20th)


# ---------------------------------------------------------------------------
# Cross-dataset metrics
# ---------------------------------------------------------------------------

@pytest.fixture
async def cross_dataset_env(tmp_path):
    """SQLite env with orders + customers datasets and an explicit relationship."""
    db_path = tmp_path / "test.db"
    with transaction(str(db_path)) as conn:
        conn.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, score REAL)")
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount REAL, created_at TEXT)")
        conn.executemany("INSERT INTO customers VALUES (?, ?, ?)", [
            (1, "Alice", 90.0), (2, "Bob", 60.0), (3, "Charlie", 80.0),
        ])
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?)", [
            (1, 1, 100.0, "2025-01-15"), (2, 1, 200.0, "2025-01-20"),
            (3, 2, 50.0, "2025-02-10"), (4, 2, 75.0, "2025-02-15"),
            (5, 3, 300.0, "2025-03-05"), (6, 1, 25.0, "2025-03-20"),
        ])

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(name="db", type="sqlite", database=str(db_path)))

    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="db",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),

            DatasetField(name="total_amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    ))
    await storage.save_dataset(SlayerDataset(
        name="customers", source="customers", data_source="db",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),

            DatasetField(name="avg_score", expression="score", datatype=DataType.FLOAT),
            DatasetField(name="max_score", expression="score", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    ))

    return SlayerQueryEngine(storage=storage)


async def test_cross_model_measure_monthly(cross_dataset_env):
    """Cross-dataset metric: monthly order count + avg customer score from joined dataset."""
    engine = cross_dataset_env

    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at", granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="avg(customers.avg_score)"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    assert response.row_count == 3
    # Associated: each month averages the distinct customers its orders reach (Mar: Charlie, Alice).
    assert [r["customers.avg_score_avg"] for r in response.data] == pytest.approx([90.0, 60.0, 85.0])


async def test_cross_model_measure_no_join_raises(cross_dataset_env):
    """A metric whose first segment names no dataset is an unknown reference."""
    engine = cross_dataset_env

    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(nonexistent.some_measure)")],
    )
    with pytest.raises(UnknownReferenceError, match="nonexistent"):
        await engine.execute(query)


async def test_cross_model_measure_with_target_join_filters(cross_dataset_env):
    """Cross-dataset metric CTE must include filters reachable from the target dataset.

    Based on Q9 benchmark: policy_amount.total_policy_amount:sum with filters on
    premium (has_premium='1', constant dim — INNER JOIN does the filtering) and
    agreement_party_role (party_role_code='PH'). Both are reachable from
    policy_amount's relationship graph. Without the re-rooted subquery fix, these filters
    would be stripped from the cross-dataset CTE, producing wrong aggregates.
    """
    engine = cross_dataset_env
    tmp = tempfile.mkdtemp()
    db_path = f"{tmp}/test.db"
    with transaction(db_path) as conn:
        conn.execute("CREATE TABLE policy (policy_identifier INTEGER PRIMARY KEY, policy_number TEXT)")
        conn.execute("CREATE TABLE policy_amount (policy_amount_identifier INTEGER PRIMARY KEY, policy_identifier INTEGER, policy_amount REAL)")
        conn.execute("CREATE TABLE premium (policy_amount_identifier INTEGER PRIMARY KEY)")
        conn.execute("CREATE TABLE agreement_party_role (agreement_identifier INTEGER, party_role_code TEXT)")

        # Policy 1: 2 amounts (100, 200), both have premium rows, PH role
        # Policy 2: 2 amounts (300, 400), only 300 has a premium row, PH role
        # Policy 3: 1 amount (500), has premium, but AG role (not PH)
        conn.executemany("INSERT INTO policy VALUES (?, ?)", [
            (1, "POL-001"), (2, "POL-002"), (3, "POL-003"),
        ])
        conn.executemany("INSERT INTO policy_amount VALUES (?, ?, ?)", [
            (10, 1, 100.0), (11, 1, 200.0),
            (20, 2, 300.0), (21, 2, 400.0),
            (30, 3, 500.0),
        ])
        # Premium rows: existence = is a premium. Amount 21 has no premium row.
        conn.executemany("INSERT INTO premium VALUES (?)", [
            (10,), (11,), (20,), (30,),
        ])
        conn.executemany("INSERT INTO agreement_party_role VALUES (?, ?)", [
            (1, "PH"), (2, "PH"), (3, "AG"),
        ])

    storage_dir = f"{tmp}/storage"
    os.makedirs(storage_dir)
    storage = YAMLStorage(base_dir=storage_dir)
    await storage.save_datasource(DatasourceConfig(name="db", type="sqlite", database=db_path))

    await storage.save_dataset(SlayerDataset(
        name="policy", source="policy", data_source="db",
        fields=[
            DatasetField(name="policy_identifier", datatype=DataType.FLOAT),
            DatasetField(name="policy_number", datatype=DataType.STRING),

        ], primary_key=['policy_identifier'],
        relationships=[
            DatasetRelationship(to="policy_amount", from_columns=["policy_identifier"], to_columns=["policy_identifier"], join_type="inner"),
            DatasetRelationship(to="agreement_party_role", from_columns=["policy_identifier"], to_columns=["agreement_identifier"], join_type="inner"),
        ],
    ))
    await storage.save_dataset(SlayerDataset(
        name="policy_amount", source="policy_amount", data_source="db",
        fields=[
            DatasetField(name="policy_amount_identifier", datatype=DataType.FLOAT),
            DatasetField(name="policy_identifier", datatype=DataType.FLOAT),
DatasetField(name="total_policy_amount", expression="policy_amount", datatype=DataType.FLOAT)
        ], primary_key=['policy_amount_identifier'],
        relationships=[
            DatasetRelationship(to="premium", from_columns=["policy_amount_identifier"], to_columns=["policy_amount_identifier"], join_type="inner"),
            DatasetRelationship(to="agreement_party_role", from_columns=["policy_identifier"], to_columns=["agreement_identifier"], join_type="inner"),
        ],
    ))
    await storage.save_dataset(SlayerDataset(
        name="premium", source="premium", data_source="db",
        fields=[
            DatasetField(name="policy_amount_identifier", datatype=DataType.FLOAT),
            DatasetField(name="has_premium", expression="1", datatype=DataType.STRING),
        ], primary_key=['policy_amount_identifier'],
    ))
    await storage.save_dataset(SlayerDataset(
        name="agreement_party_role", source="agreement_party_role", data_source="db",
        fields=[
            DatasetField(name="agreement_identifier", datatype=DataType.FLOAT),
            DatasetField(name="party_role_code", datatype=DataType.STRING),
        ], primary_key=['agreement_identifier'],
    ))

    engine = SlayerQueryEngine(storage=storage)

    # Q9-style query: cross-dataset metric with filters on target's relationship graph
    query = SlayerQuery(
        population="policy",
        metrics=[QueryMetric(metric="sum(policy.policy_amount.total_policy_amount)")],
        dimensions=[QueryDimension(field="policy.policy_number")],
        filters=[
            "policy.agreement_party_role.party_role_code = 'PH'",
            "policy.policy_amount.premium.has_premium = 1",
        ],
    )
    response = await engine.execute(query)

    # With both filters applied in the cross-dataset CTE:
    # POL-001: amounts 100+200=300 (both have premium rows, PH)
    # POL-002: only amount 300 has a premium row (INNER JOIN excludes 400)
    # POL-003: excluded (AG role, not PH)
    assert response.row_count == 2
    data_by_policy = {row["policy.policy_number"]: row for row in response.data}
    assert "POL-001" in data_by_policy
    assert "POL-002" in data_by_policy
    assert "POL-003" not in data_by_policy
    assert data_by_policy["POL-001"]["policy.policy_amount.total_policy_amount_sum"] == pytest.approx(300.0)
    assert data_by_policy["POL-002"]["policy.policy_amount.total_policy_amount_sum"] == pytest.approx(300.0)


async def test_transform_on_cross_model(cross_dataset_env):
    """Transforms on cross-dataset metrics work (applied after the cross-dataset join)."""
    engine = cross_dataset_env

    # cumsum of avg customer score per month
    query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at", granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="avg(customers.avg_score)"),
            QueryMetric(metric="cumsum(avg(customers.avg_score))", alias="running"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )
    response = await engine.execute(query)

    # cumsum over the associated monthly averages 90, 60, 85.
    assert [r["running"] for r in response.data] == pytest.approx([90.0, 150.0, 235.0])


# ---------------------------------------------------------------------------
# Query as dataset (multistage queries)
# ---------------------------------------------------------------------------

async def test_query_backed_model_count(integration_env):
    """A named query can be used as the dataset for another query via list."""
    engine = integration_env

    # Inner: monthly order counts (3 months), named for reference
    inner = SlayerQuery(
        name="monthly",
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at", granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total_amount)")],
    )

    # Outer: count how many months exist (references "monthly" by name)
    outer = SlayerQuery(population="monthly", metrics=[QueryMetric(metric="count(monthly.*)")])
    response = await engine.execute(query=[inner, outer])

    assert response.row_count == 1
    assert response.data[0]["monthly._count"] == 3


async def test_query_backed_model_aggregate(integration_env):
    """Outer query can aggregate over inner query's computed values."""
    engine = integration_env

    inner = SlayerQuery(
        name="monthly",
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at", granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
    )

    outer = SlayerQuery(population="monthly", metrics=[QueryMetric(metric="sum(monthly.total_amount_sum)")])
    response = await engine.execute(query=[inner, outer])

    assert response.row_count == 1
    assert response.data[0]["monthly.total_amount_sum_sum"] == pytest.approx(750.0)


async def test_create_model_from_query(integration_env: SlayerQueryEngine):
    """A query can be saved as a permanent dataset and then queried by name."""
    engine = integration_env

    # Create a monthly summary dataset from a query
    source_query = SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at", granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total_amount)")],
    )
    saved = await engine.create_dataset_from_query(
        query=source_query, name="monthly_summary",
    )

    # Verify dataset structure
    dim_names = [d.name for d in saved.fields]
    assert "created_at" in dim_names
    assert "_count" in dim_names
    assert "total_amount_sum" in dim_names
    assert saved.source_queries is not None

    # Query the saved dataset by name
    result = await engine.execute(query=SlayerQuery(
        population="monthly_summary", metrics=[QueryMetric(metric="count(monthly_summary.*)")],
    ))
    assert result.data[0]["monthly_summary._count"] == 3

    # Re-aggregate over saved dataset
    result2 = await engine.execute(query=SlayerQuery(
        population="monthly_summary", metrics=[QueryMetric(metric="sum(monthly_summary.total_amount_sum)")],
    ))
    assert result2.data[0]["monthly_summary.total_amount_sum_sum"] == pytest.approx(750.0)


async def test_query_list_with_joins(cross_dataset_env):
    """A query list where the main query joins to a named sub-query."""
    engine = cross_dataset_env

    # Sub-query: average customer score per customer
    sub = SlayerQuery(
        name="customer_scores",
        population="customers",
        dimensions=[QueryDimension(field="customers.id")],
        metrics=[QueryMetric(metric="avg(customers.avg_score)")],
    )

    # Main query: monthly orders joined to customer_scores
    # In the virtual dataset, inner metrics become dimensions with auto-generated
    # SUM/AVG metrics. Use avg_score_avg to re-average the inner avg_score.
    main = SlayerQuery(
        population="orders",
        extensions=[DatasetExtension.model_validate({
            "dataset": "orders",
            "relationships": [{"to": "customer_scores", "from_columns": ["customer_id"], "to_columns": ["id"]}],
        })],
        time_dimensions=[TimeDimension(
            field="orders.created_at", granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="avg(customer_scores.avg_score_avg)"),
        ],
        order=[OrderItem(field="orders.created_at", direction="asc")],
    )

    response = await engine.execute(query=[sub, main])

    assert response.row_count == 3
    # Associated: each month averages the distinct customer_scores rows its orders reach.
    assert [r["customer_scores.avg_score_avg_avg"] for r in response.data] == pytest.approx([90.0, 60.0, 85.0])


async def test_sibling_stage_joins_dag(cross_dataset_env):
    """3-stage DAG: a non-final named stage joins a prior named stage.

    ``kpis`` aggregates per customer; ``tagged``
    is a non-final named stage whose source is ``customers`` extended with
    a relationship back to ``kpis`` and pulls the kpis sum in as a relationship-traversed
    dimension; the final stage re-aggregates ``tagged`` across the
    population.

    Pre-fix this raises ``ValueError: Model 'kpis' not found`` at
    enrichment time because ``the legacy query-backed wrap`` dropped the named_queries
    dict when enriching a non-final stage.
    """
    engine = cross_dataset_env
    queries = [
        SlayerQuery(
            name="kpis",
            population="orders",
            dimensions=[QueryDimension(field="orders.customer_id")],
            metrics=[QueryMetric(metric="sum(orders.total_amount)")],
        ),
        SlayerQuery(
            name="tagged",
            population="customers",
            extensions=[DatasetExtension.model_validate({
                "dataset": "customers",
                "relationships": [{"to": "kpis", "from_columns": ["id"], "to_columns": ["customer_id"]}],
            })],
            # ``kpis.total_amount_sum`` is a relationship-traversed dimension, so
            # each customer row carries their own kpis sum.
            dimensions=[QueryDimension(field="customers.name"), QueryDimension(field="kpis.total_amount_sum")],
        ),
        SlayerQuery(
            population="tagged",
            metrics=[QueryMetric(metric="max(tagged.kpis__total_amount_sum)")],
        ),
    ]
    response = await engine.execute(query=queries)

    # Per-customer totals: Alice (1) = 100+200+25 = 325; Bob (2) = 50+75 = 125;
    # Charlie (3) = 300. Final stage takes the max of the per-customer totals.
    assert response.row_count == 1
    [row] = response.data
    [val] = [v for k, v in row.items() if "max" in k.lower()]
    assert val == pytest.approx(325.0), row


# ---------------------------------------------------------------------------
# Expanded dimensions (SQL expressions)
# ---------------------------------------------------------------------------

async def test_sql_dimension_via_model_extension(integration_env):
    """Computed CASE dimension buckets amounts."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="CASE WHEN orders.amount > 100 THEN 'high' ELSE 'low' END", alias="tier")],
        metrics=[QueryMetric(metric="count(orders.*)")],
    )
    response = await engine.execute(query)

    by_tier = {r["tier"]: r["orders._count"] for r in response.data}
    assert by_tier["high"] == 2
    assert by_tier["low"] == 4


async def test_sql_dimension_with_regular(integration_env):
    """Computed dimension mixed with a regular dimension."""
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status"), QueryDimension(field="CASE WHEN orders.amount > 100 THEN 'high' ELSE 'low' END", alias="tier")],
        metrics=[QueryMetric(metric="count(orders.*)")],
    )
    response = await engine.execute(query)

    # completed has 3 orders: 100(low), 200(high), 300(high)
    data = {(r["orders.status"], r["tier"]): r["orders._count"] for r in response.data}
    assert data[("completed", "high")] == 2
    assert data[("completed", "low")] == 1


async def test_formula_dimension_via_query_list(integration_env):
    """Expression dimensions on aggregates work via multistage query list."""
    engine = integration_env

    # Inner: compute monthly totals
    inner = SlayerQuery(
        name="monthly",
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at", granularity=TimeGranularity.MONTH,
        )],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
    )

    # Outer: group by amount tier computed over the inner query's result
    outer = SlayerQuery(
        population="monthly",
        dimensions=[QueryDimension(field="CASE WHEN monthly.total_amount_sum > 200 THEN 'high' ELSE 'low' END", alias="amount_tier")],
        metrics=[QueryMetric(metric="count(monthly.*)")],
    )

    response = await engine.execute(query=[inner, outer])

    # Jan(300)=high, Feb(125)=low, Mar(325)=high
    by_tier = {r["amount_tier"]: r["monthly._count"] for r in response.data}
    assert by_tier["high"] == 2
    assert by_tier["low"] == 1


async def test_multistage_renamed_measure_returns_non_null(integration_env: SlayerQueryEngine):
    """A 2-stage query-backed dataset where the inner stage
    renames its aggregated metric via ``name=`` must return non-NULL values
    for the renamed column when executed end-to-end.

    Before the fix: the inner-stage wrap silently emits ``amount_sum``
    (canonical) instead of the user-supplied ``rev``, so the outer stage's
    ``sum(rev)`` either errors at SQL-gen time or surfaces NULLs in the result
    column. After the fix: the inner stage exposes ``rev`` and the outer
    stage's sum equals the precomputed total.
    """
    engine = integration_env

    saved = SlayerDataset(
        name="renamed_metric",
        data_source="test_sqlite",
        source_queries=[
            SlayerQuery(
                name="raw",
                population="orders",
                dimensions=[QueryDimension(field="orders.status")],
                metrics=[QueryMetric(metric="sum(orders.amount)", alias="rev")],
            ),
            SlayerQuery(
                population="raw",
                metrics=[QueryMetric(metric="sum(raw.rev)")],
            ),
        ],
    )
    await engine.save_dataset(saved)

    response = await engine.execute("renamed_metric")
    assert response.row_count == 1, (
        f"expected single row from outer rev:sum, got {response.row_count}: {response.data}"
    )
    # Outer stage emits ``raw.rev_sum`` (canonical for stage 2).
    row = response.data[0]
    assert "raw.rev_sum" in row, (
        f"expected column 'raw.rev_sum' in result row, got keys: {list(row.keys())}"
    )
    value = row["raw.rev_sum"]
    assert value is not None, (
        f"renamed metric must surface a non-NULL value, got NULL in row: {row}"
    )
    # 100 + 200 + 50 + 75 + 300 + 25 = 750  # NOSONAR(S125) — arithmetic explanation, not commented-out code
    assert value == pytest.approx(750.0), (
        f"sum of inner-stage 'rev' across all status buckets must equal 750, got {value}"
    )


async def test_circular_query_reference_raises(integration_env):
    """Mutually-referential named queries should error clearly. The
    runtime list path auto-sorts via Kahn's algorithm;
    when two stages reference each other neither can ever drop to in-degree
    zero, so the cycle surfaces as a ``ValueError`` naming both stages and
    explaining the rule rather than a generic "Circular reference" trace.
    """
    engine = integration_env

    q1 = SlayerQuery(name="a", population="b", metrics=[QueryMetric(metric="count(b.*)")])
    q2 = SlayerQuery(name="b", population="a", metrics=[QueryMetric(metric="count(a.*)")])
    main = SlayerQuery(population="a", metrics=[QueryMetric(metric="count(a.*)")])
    with pytest.raises(ValueError, match=r"[Cc]ycle in query list|cyclic dependency"):
        await engine.execute(query=[q1, q2, main])


async def _mutual_relationship_engine(tmp_path, *, ab_name=None, ba_name=None):
    """Engine over datasets a/b with mutual declared relationships (optionally named)."""
    db_path = tmp_path / "test.db"
    with transaction(str(db_path)) as conn:
        conn.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, b_id INTEGER)")
        conn.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, a_id INTEGER)")
        conn.executemany("INSERT INTO a VALUES (?, ?)", [(1, 1)])
        conn.executemany("INSERT INTO b VALUES (?, ?)", [(1, 1)])

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(name="db", type="sqlite", database=str(db_path)))

    await storage.save_dataset(SlayerDataset(
        name="a", source="a", data_source="db",
        fields=[DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                    DatasetField(name="b_id", expression="b_id", datatype=DataType.FLOAT),

        ],
        relationships=[DatasetRelationship(to="b", from_columns=["b_id"], to_columns=["id"], name=ab_name)],
    ))
    await storage.save_dataset(SlayerDataset(
        name="b", source="b", data_source="db",
        fields=[DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                    DatasetField(name="a_id", expression="a_id", datatype=DataType.FLOAT),
                    DatasetField(name="unique_b_field", expression="id", datatype=DataType.FLOAT),

        ],
        relationships=[DatasetRelationship(to="a", from_columns=["a_id"], to_columns=["id"], name=ba_name)],
    ))
    return SlayerQueryEngine(storage=storage)


def _b_a_unique_field_query(hop1: str, hop2: str) -> SlayerQuery:
    # "unique_b_field" only exists on dataset b, so translation can't short-circuit.
    return SlayerQuery(
        population="a",
        dimensions=[QueryDimension(field=f"a.{hop1}.{hop2}.unique_b_field")],
        metrics=[QueryMetric(metric="count(a.*)")],
    )


async def test_unnamed_parallel_edges_fail_closed(tmp_path):
    """Two unnamed edges between the same pair make the hop ambiguous."""
    engine = await _mutual_relationship_engine(tmp_path)
    query = _b_a_unique_field_query("b", "a")
    with pytest.raises(AmbiguousRelationshipPathError, match="2 edges"):
        await engine.execute(query)


async def test_circular_join_graph_is_taken_as_written(tmp_path):
    """A named-edge query path that revisits a dataset runs as written."""
    engine = await _mutual_relationship_engine(tmp_path, ab_name="fwd", ba_name="back")
    query = SlayerQuery(
        population="a",
        dimensions=[QueryDimension(field="a.fwd.back.id")],
        metrics=[QueryMetric(metric="count(a.*)", alias="n")],
    )
    resp = await engine.execute(query)
    assert [(float(r["a.fwd.back.id"]), r["n"]) for r in resp.data] == [(1.0, 1)]


# ---------------------------------------------------------------------------
# Dataset filters on joined fields
# ---------------------------------------------------------------------------

async def test_model_filter_on_joined_column(tmp_path):
    """Dataset-level filter on a joined field applies WHERE correctly."""
    db_path = tmp_path / "test.db"
    with transaction(str(db_path)) as conn:
        conn.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, region TEXT)")
        conn.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, amount REAL)")
        conn.executemany("INSERT INTO customers VALUES (?, ?, ?)", [
            (1, "Alice", "US"), (2, "Bob", "EU"), (3, "Charlie", "US")])
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?)", [
            (1, 1, 100), (2, 1, 200), (3, 2, 50), (4, 3, 300)])

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(name="db", type="sqlite", database=str(db_path)))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="db",
        fields=[
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
DatasetField(name="total", expression="amount", datatype=DataType.FLOAT)
        ],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
        filters=["customers.region == 'US'"],
    ))
    await storage.save_dataset(SlayerDataset(
        name="customers", source="customers", data_source="db",
        fields=[DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                    DatasetField(name="name", expression="name", datatype=DataType.STRING),
                    DatasetField(name="region", expression="region", datatype=DataType.STRING),

        ],
    ))

    engine = SlayerQueryEngine(storage=storage)

    # Dataset filter "customers.region == 'US'" should exclude Bob (EU)
    result = await engine.execute(SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="customers.name")],
        metrics=[QueryMetric(metric="count(orders.*)")],
    ))

    names = {r["customers.name"] for r in result.data}
    assert "Alice" in names
    assert "Charlie" in names
    assert "Bob" not in names  # Filtered by dataset filter

    # JOIN must be included even though the filter (not the dimension) needs it
    assert "LEFT JOIN" in result.sql
    assert "customers" in result.sql


# ---------------------------------------------------------------------------
# Diamond relationships — same table reached via two different paths
# ---------------------------------------------------------------------------

@pytest.fixture
async def diamond_env(tmp_path):
    """Schema: shipments → customers → regions, shipments → warehouses → regions.

    Two paths to regions, requiring path-based aliases to disambiguate.
    """
    db_path = tmp_path / "diamond.db"
    with transaction(str(db_path)) as conn:
        conn.execute("CREATE TABLE regions (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT, region_id INTEGER REFERENCES regions(id))")
        conn.execute("CREATE TABLE warehouses (id INTEGER PRIMARY KEY, name TEXT, region_id INTEGER REFERENCES regions(id))")
        conn.execute("""
            CREATE TABLE shipments (
                id INTEGER PRIMARY KEY,
                amount REAL,
                customer_id INTEGER REFERENCES customers(id),
                warehouse_id INTEGER REFERENCES warehouses(id)
            )
        """)
        conn.executemany("INSERT INTO regions VALUES (?, ?)", [
            (1, "US"), (2, "EU"), (3, "Asia"),
        ])
        conn.executemany("INSERT INTO customers VALUES (?, ?, ?)", [
            (1, "Alice", 1), (2, "Bob", 2),
        ])
        conn.executemany("INSERT INTO warehouses VALUES (?, ?, ?)", [
            (1, "WH-East", 1), (2, "WH-West", 3),
        ])
        conn.executemany("INSERT INTO shipments VALUES (?, ?, ?, ?)", [
            (1, 100, 1, 1),  # Alice(US) from WH-East(US)
            (2, 200, 1, 2),  # Alice(US) from WH-West(Asia)
            (3, 50, 2, 1),   # Bob(EU) from WH-East(US)
            (4, 150, 2, 2),  # Bob(EU) from WH-West(Asia)
        ])

    storage = YAMLStorage(base_dir=str(tmp_path / "slayer_data"))
    ds = DatasourceConfig(name="diamond_db", type="sqlite", database=str(db_path))
    await storage.save_datasource(ds)
    engine = SlayerQueryEngine(storage=storage)
    models = await ingestion.ingest_datasource_async(ds, client=engine.client_for(ds))
    for m in models:
        await storage.save_dataset(m)

    return engine, storage


async def test_diamond_joins_both_paths(diamond_env: tuple[SlayerQueryEngine, StorageBackend]):
    """Query both customer region and warehouse region in one query — must not collide."""
    engine, storage = diamond_env

    # Verify the ingested dataset has its own fields (not flattened joined dims)
    shipments = await storage.get_dataset("shipments")
    assert shipments is not None
    dim_names = {d.name for d in shipments.fields}
    assert "customer_id" in dim_names
    assert "warehouse_id" in dim_names
    # Joined dimensions are resolved via the relationship graph, not pre-flattened
    assert not any("." in name for name in dim_names)

    # Query both region paths simultaneously — resolved via relationship graph
    result = await engine.execute(query=SlayerQuery(
        population="shipments",
        dimensions=[
            QueryDimension(field="customers.regions.name"),
            QueryDimension(field="warehouses.regions.name"),
        ],
        metrics=[QueryMetric(metric="count(shipments.*)")],
    ))

    # Should have 4 rows: (US, US), (US, Asia), (EU, US), (EU, Asia)
    rows = {
        (r["customers.regions.name"], r["warehouses.regions.name"]): r["shipments._count"]
        for r in result.data
    }
    assert len(rows) == 4
    assert rows[("US", "US")] == 1    # Alice from WH-East
    assert rows[("US", "Asia")] == 1  # Alice from WH-West
    assert rows[("EU", "US")] == 1    # Bob from WH-East
    assert rows[("EU", "Asia")] == 1  # Bob from WH-West

    # SQL must have two different aliases for regions
    assert result.sql is not None
    assert "customers__regions" in result.sql
    assert "warehouses__regions" in result.sql


async def test_sqlite_ingest_has_no_descriptions(diamond_env: tuple[Any, StorageBackend]):
    """SQLite has no table/column comments — ingested descriptions stay None."""
    _, storage = diamond_env
    shipments = await storage.get_dataset("shipments")
    assert shipments is not None
    assert shipments.description is None
    assert all(c.description is None for c in shipments.fields)


async def test_query_filter_on_joined_dimension(diamond_env):
    """Query-level filter on a joined dimension resolves through the dataset."""
    engine, _ = diamond_env

    result = await engine.execute(query=SlayerQuery(
        population="shipments",
        metrics=[QueryMetric(metric="count(shipments.*)")],
        filters=["customers.regions.name == 'US'"],
    ))

    assert result.data[0]["shipments._count"] == 2  # Alice's 2 shipments
    # Filter must use the path-based alias in SQL
    assert "customers__regions" in result.sql


async def test_diamond_joins_single_path(diamond_env):
    """Query only one path — should work without including the other."""
    engine, _ = diamond_env

    result = await engine.execute(query=SlayerQuery(
        population="shipments",
        dimensions=[QueryDimension(field="customers.regions.name")],
        metrics=[QueryMetric(metric="count(shipments.*)")],
    ))

    by_region = {r["customers.regions.name"]: r["shipments._count"] for r in result.data}
    assert by_region["US"] == 2  # Alice: 2 shipments
    assert by_region["EU"] == 2  # Bob: 2 shipments


# ---------------------------------------------------------------------------
# Filtered metrics
# ---------------------------------------------------------------------------


async def test_filtered_measure_sum(integration_env: SlayerQueryEngine):
    """Metric with filter produces CASE WHEN — only matching rows aggregated."""
    engine = integration_env
    storage = engine.storage

    # Add a filtered metric: only sum completed orders' amounts
    orders = await storage.get_dataset("orders")
    assert orders is not None
    orders.fields.append(
        DatasetField(name="completed_revenue", expression="amount", filter="status = 'completed'", datatype=DataType.FLOAT)
    )
    await storage.save_dataset(orders)

    result = await engine.execute(query=SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="sum(orders.total_amount)"),
            QueryMetric(metric="sum(orders.completed_revenue)"),
        ],
    ))
    assert result.row_count == 1
    row = result.data[0]
    total = row["orders.total_amount_sum"]
    completed = row["orders.completed_revenue_sum"]
    assert total == pytest.approx(750.0)
    assert completed == pytest.approx(600.0)


async def test_filtered_measure_count(integration_env: SlayerQueryEngine):
    """Filtered count metric counts only matching rows."""
    engine = integration_env
    storage = engine.storage

    orders = await storage.get_dataset("orders")
    assert orders is not None
    orders.fields.append(
        DatasetField(name="completed_count", expression="id", filter="status = 'completed'", datatype=DataType.FLOAT)
    )
    await storage.save_dataset(orders)

    result = await engine.execute(query=SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="count(orders.*)"),
            QueryMetric(metric="count(orders.completed_count)"),
        ],
    ))
    row = result.data[0]
    total = row["orders._count"]
    completed = row["orders.completed_count_count"]
    assert total == 6
    assert completed == 3


async def test_filtered_measure_with_dimensions(integration_env: SlayerQueryEngine):
    """Filtered metric works with GROUP BY dimensions."""
    engine = integration_env
    storage = engine.storage

    orders = await storage.get_dataset("orders")
    assert orders is not None
    orders.fields.append(
        DatasetField(name="completed_revenue", expression="amount", filter="status = 'completed'", datatype=DataType.FLOAT)
    )
    await storage.save_dataset(orders)

    result = await engine.execute(query=SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="sum(orders.completed_revenue)")],
        dimensions=[QueryDimension(field="orders.status")],
    ))
    # Completed status row should have a value; others should be NULL
    for row in result.data:
        if row["orders.status"] == "completed":
            assert row["orders.completed_revenue_sum"] is not None
            assert row["orders.completed_revenue_sum"] > 0
        else:
            # Non-completed rows: the CASE WHEN produces NULL, SUM of NULLs is NULL
            assert row["orders.completed_revenue_sum"] is None


async def test_filtered_last_picks_correct_row(integration_env: SlayerQueryEngine):
    """A ``DatasetField.filter`` masks the value and never restricts the ranking: ``last``
    picks the globally latest row and reads its masked value (NULL when that row
    fails the filter).

    Fixture: orders (1..6), Order 6 (pending, Mar-20) is globally latest,
    Order 5 (completed, 300.0, Mar-5) is the latest completed.
    """
    engine = integration_env
    storage = engine.storage

    orders = await storage.get_dataset("orders")
    assert orders is not None
    orders.fields.append(
        DatasetField(name="completed_latest", expression="amount", filter="status = 'completed'", datatype=DataType.FLOAT)
    )
    await storage.save_dataset(orders)

    # Query with monthly granularity so we get per-month last values
    result = await engine.execute(query=SlayerQuery(
        population="orders",
        time_dimensions=[
            TimeDimension(
                field="orders.created_at",
                granularity=TimeGranularity.MONTH,
            ),
        ],
        metrics=[
            QueryMetric(metric="last(orders.completed_latest)"),
            QueryMetric(metric="last(orders.latest_amount)"),
        ],
    ))
    rows_by_month = {row["orders.created_at"]: row for row in result.data}
    # March: the globally latest row is Order 6 (pending) — its masked value is
    # NULL; the older completed Order 5 (300.0) is not reached (a WHERE belongs
    # in the query).
    mar = rows_by_month["2025-03-01 00:00:00"]
    assert mar["orders.completed_latest_last"] is None
    assert mar["orders.latest_amount_last"] == pytest.approx(25.0)  # unfiltered picks Order 6

    # January: latest is Order 2 (completed, 200.0) — passes filter
    jan = rows_by_month["2025-01-01 00:00:00"]
    assert jan["orders.completed_latest_last"] == pytest.approx(200.0)

    # February: no completed orders — should be NULL
    feb = rows_by_month["2025-02-01 00:00:00"]
    assert feb["orders.completed_latest_last"] is None


async def test_time_dimension_label_fallback(integration_env: SlayerQueryEngine):
    """Time dimension inherits label from dataset dimension definition."""
    engine = integration_env
    storage = engine.storage

    orders = await storage.get_dataset("orders")
    assert orders is not None
    for d in orders.fields:
        if d.name == "created_at":
            d.label = "Order Date"
    await storage.save_dataset(orders)

    # Query with time dimension but no explicit label on TimeDimension
    result = await engine.execute(query=SlayerQuery(
        population="orders",
        time_dimensions=[
            TimeDimension(
                field="orders.created_at",
                granularity=TimeGranularity.MONTH,
            ),
        ],
        metrics=[QueryMetric(metric="sum(orders.total_amount)")],
    ))
    # The dataset-level label should propagate through
    td_meta = result.attributes.dimensions.get("orders.created_at")
    assert td_meta is not None
    assert td_meta.label == "Order Date"


async def test_label_propagation_enrichment(integration_env: SlayerQueryEngine):
    """Dataset-level labels propagate through enrichment to query results."""
    engine = integration_env
    storage = engine.storage

    orders = await storage.get_dataset("orders")
    assert orders is not None
    # Add labels to a dimension and metric
    for d in orders.fields:
        if d.name == "status":
            d.label = "Order Status"
    orders.fields.append(
        DatasetField(name="labeled_rev", expression="amount", label="Total Revenue", datatype=DataType.FLOAT)
    )
    await storage.save_dataset(orders)

    result = await engine.execute(query=SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="max(orders.labeled_rev)")],
        dimensions=[QueryDimension(field="orders.status")],
    ))
    # Labels should appear in result meta
    status_meta = result.attributes.dimensions.get("orders.status")
    assert status_meta is not None
    assert status_meta.label == "Order Status"
    rev_meta = result.attributes.metrics.get("orders.labeled_rev_max")
    assert rev_meta is not None
    assert rev_meta.label == "Total Revenue"


# ---------------------------------------------------------------------------
# Median / percentile via SQLite Python UDFs
#
# SQLite has no native MEDIAN/PERCENTILE_CONT. SLayer registers Python
# aggregates on each new SQLite connection (slayer/sql/dialects/sqlite.py); these
# tests exercise them end-to-end through the engine.
# ---------------------------------------------------------------------------


async def test_median_sqlite(integration_env):
    """Median of order amounts: [25, 50, 75, 100, 200, 300] -> 87.5."""
    engine = integration_env
    response = await engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="median(orders.total_amount)")],
    ))
    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_median"] == pytest.approx(87.5)


async def test_percentile_sqlite_quartiles(integration_env):
    """P25 and P75 of [25, 50, 75, 100, 200, 300] with linear interpolation."""
    engine = integration_env
    response = await engine.execute(SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="percentile(orders.total_amount, p=0.25)"),
            QueryMetric(metric="percentile(orders.total_amount, p=0.75)"),
        ],
    ))
    assert response.row_count == 1
    row = response.data[0]
    assert row["orders.total_amount_percentile_p_0_25"] == pytest.approx(56.25)
    assert row["orders.total_amount_percentile_p_0_75"] == pytest.approx(175.0)


async def test_median_grouped_sqlite(integration_env):
    """Median per status — confirms UDFs reset state between groups.

    completed: [100, 200, 300] -> 200
    pending:   [25, 50]        -> 37.5
    cancelled: [75]            -> 75
    """
    engine = integration_env
    response = await engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="median(orders.total_amount)")],
        dimensions=[QueryDimension(field="orders.status")],
    ))
    by_status = {
        row["orders.status"]: row["orders.total_amount_median"]
        for row in response.data
    }
    assert by_status["completed"] == pytest.approx(200)
    assert by_status["pending"] == pytest.approx(37.5)
    assert by_status["cancelled"] == pytest.approx(75)


async def test_median_empty_result_sqlite(integration_env):
    """Median on a filter that matches no rows yields NULL."""
    engine = integration_env
    response = await engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="median(orders.total_amount)")],
        filters=["orders.status == 'nonexistent'"],
    ))
    assert response.row_count == 1
    assert response.data[0]["orders.total_amount_median"] is None


async def test_sqlite_udf_pool_reuse(integration_env):
    """Confirms the connect event re-registers UDFs on every new pooled
    connection (not just the first). We dispose the cached SA engine between
    the two executes so the second one opens a brand-new physical DBAPI
    connection, which forces the connect listener to fire again.
    """
    engine = integration_env
    q = SlayerQuery(population="orders", metrics=[QueryMetric(metric="median(orders.total_amount)")])
    r1 = await engine.execute(q)
    # Dispose the cached engine so the second execute opens a fresh physical
    # connection and the connect listener (UDF registration) fires again.
    engine_factory.reset_cache()
    r2 = await engine.execute(q)
    assert r1.data[0]["orders.total_amount_median"] == pytest.approx(87.5)
    assert r2.data[0]["orders.total_amount_median"] == pytest.approx(87.5)


# ---------------------------------------------------------------------------
# Math/stat UDFs end-to-end on SQLite
# ---------------------------------------------------------------------------


@pytest.fixture
async def stat_env(tmp_path):
    """Independent fixture with a richer numeric dataset for stat UDFs."""
    db_path = tmp_path / "stat.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE samples (
                id INTEGER PRIMARY KEY,
                x REAL NOT NULL,
                y REAL NOT NULL,
                bucket TEXT NOT NULL
            )
            """
        )
        rows = [
            # bucket "a": linearly correlated x,y (corr ≈ 1)
            (1, 1.0, 2.0, "a"),
            (2, 2.0, 4.0, "a"),
            (3, 3.0, 6.0, "a"),
            (4, 4.0, 8.0, "a"),
            (5, 5.0, 10.0, "a"),
            # bucket "b": noisy positive correlation
            (6, 1.0, 1.9, "b"),
            (7, 2.0, 4.2, "b"),
            (8, 3.0, 5.7, "b"),
            (9, 4.0, 8.1, "b"),
            (10, 5.0, 10.3, "b"),
        ]
        cur.executemany("INSERT INTO samples VALUES (?, ?, ?, ?)", rows)

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="stat_sqlite", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(
        SlayerDataset(
            name="samples",
            source="samples",
            data_source="stat_sqlite",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="x", expression="x", datatype=DataType.FLOAT),
                DatasetField(name="y", expression="y", datatype=DataType.FLOAT),
                DatasetField(name="bucket", expression="bucket", datatype=DataType.STRING),
                # DatasetField.sql exercising scalar math UDFs
                DatasetField(name="ln_x", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="ln(x)")]), datatype=DataType.FLOAT),
                DatasetField(name="sqrt_x", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="sqrt(x)")]), datatype=DataType.FLOAT),
                DatasetField(name="x_squared", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="pow(x, 2)")]), datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
    )
    return SlayerQueryEngine(storage=storage), statistics


async def test_stddev_samp_sqlite(stat_env):
    """latency:stddev_samp end-to-end on SQLite — value matches Python."""
    engine, statistics = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="stddev_samp(samples.x)")],
        )
    )
    assert response.data[0]["samples.x_stddev_samp"] == pytest.approx(
        statistics.stdev([1, 2, 3, 4, 5, 1, 2, 3, 4, 5]), rel=1e-9
    )


async def test_stddev_pop_sqlite(stat_env):
    engine, statistics = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="stddev_pop(samples.x)")],
        )
    )
    assert response.data[0]["samples.x_stddev_pop"] == pytest.approx(
        statistics.pstdev([1, 2, 3, 4, 5, 1, 2, 3, 4, 5]), rel=1e-9
    )


async def test_var_samp_sqlite(stat_env):
    engine, statistics = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="var_samp(samples.x)")],
        )
    )
    assert response.data[0]["samples.x_var_samp"] == pytest.approx(
        statistics.variance([1, 2, 3, 4, 5, 1, 2, 3, 4, 5]), rel=1e-9
    )


async def test_var_pop_sqlite(stat_env):
    engine, statistics = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="var_pop(samples.x)")],
        )
    )
    assert response.data[0]["samples.x_var_pop"] == pytest.approx(
        statistics.pvariance([1, 2, 3, 4, 5, 1, 2, 3, 4, 5]), rel=1e-9
    )


async def test_corr_sqlite(stat_env):
    """price:corr(other=quantity) — perfect-positive bucket "a" yields 1.0."""
    engine, _ = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="corr(samples.x, other=samples.y)")],
            dimensions=[QueryDimension(field="samples.bucket")],
        )
    )
    by_bucket = {
        row["samples.bucket"]: row["samples.x_corr_other_y"]
        for row in response.data
    }
    assert by_bucket["a"] == pytest.approx(1.0, abs=1e-9)
    # bucket "b" should be very close to 1 but not exactly.
    assert 0.99 < by_bucket["b"] < 1.0


async def test_covar_samp_sqlite(stat_env):
    """price:covar_samp(other=quantity) end-to-end on SQLite."""
    engine, _ = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="covar_samp(samples.x, other=samples.y)")],
            dimensions=[QueryDimension(field="samples.bucket")],
        )
    )
    by_bucket = {
        row["samples.bucket"]: row["samples.x_covar_samp_other_y"]
        for row in response.data
    }
    # Bucket "a" is exactly y = 2x; sample covariance of [1..5] with [2..10]
    # is (5*1 + 4*2 + 3*3 + 2*4 + 1*5) ... compute via Python directly.
    xs_a = [1, 2, 3, 4, 5]
    ys_a = [2, 4, 6, 8, 10]
    mx, my = sum(xs_a) / 5, sum(ys_a) / 5
    expected_a = sum((x - mx) * (y - my) for x, y in zip(xs_a, ys_a)) / 4
    assert by_bucket["a"] == pytest.approx(expected_a, rel=1e-9)


async def test_covar_pop_sqlite(stat_env):
    engine, _ = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="covar_pop(samples.x, other=samples.y)")],
            dimensions=[QueryDimension(field="samples.bucket")],
        )
    )
    by_bucket = {
        row["samples.bucket"]: row["samples.x_covar_pop_other_y"]
        for row in response.data
    }
    xs_a = [1, 2, 3, 4, 5]
    ys_a = [2, 4, 6, 8, 10]
    mx, my = sum(xs_a) / 5, sum(ys_a) / 5
    expected_a = sum((x - mx) * (y - my) for x, y in zip(xs_a, ys_a)) / 5
    assert by_bucket["a"] == pytest.approx(expected_a, rel=1e-9)


async def test_stat_aggs_per_group_sqlite(stat_env):
    """stddev_samp per bucket — confirms UDFs reset state between groups."""
    engine, statistics = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="stddev_samp(samples.x)")],
            dimensions=[QueryDimension(field="samples.bucket")],
        )
    )
    by_bucket = {
        row["samples.bucket"]: row["samples.x_stddev_samp"]
        for row in response.data
    }
    assert by_bucket["a"] == pytest.approx(statistics.stdev([1, 2, 3, 4, 5]), rel=1e-9)
    assert by_bucket["b"] == pytest.approx(statistics.stdev([1, 2, 3, 4, 5]), rel=1e-9)


async def test_scalar_ln_in_column_sql(stat_env):
    """A DatasetField.sql containing `ln(x)` must execute on SQLite (UDF lookup)
    and return the math.log of every row.
    """
    engine, _ = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="sum(samples.ln_x)")],
        )
    )
    expected = sum(math.log(v) for v in [1, 2, 3, 4, 5, 1, 2, 3, 4, 5])
    assert response.data[0]["samples.ln_x_sum"] == pytest.approx(expected, rel=1e-9)


async def test_scalar_sqrt_in_column_sql(stat_env):
    engine, _ = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="sum(samples.sqrt_x)")],
        )
    )
    expected = sum(math.sqrt(v) for v in [1, 2, 3, 4, 5, 1, 2, 3, 4, 5])
    assert response.data[0]["samples.sqrt_x_sum"] == pytest.approx(expected, rel=1e-9)


async def test_scalar_pow_in_column_sql(stat_env):
    """`pow(x, 2)` exercises the 2-arg power UDF."""
    engine, _ = stat_env
    response = await engine.execute(
        SlayerQuery(
            population="samples",
            metrics=[QueryMetric(metric="sum(samples.x_squared)")],
        )
    )
    expected = sum(v ** 2 for v in [1, 2, 3, 4, 5, 1, 2, 3, 4, 5])
    assert response.data[0]["samples.x_squared_sum"] == pytest.approx(expected, rel=1e-9)


async def test_n_one_bucket_returns_postgres_semantics(tmp_path):
    """With a single sample, stddev_samp/var_samp must be NULL and
    stddev_pop/var_pop must be 0 — matching Postgres."""
    db_path = tmp_path / "single.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE one (id INTEGER PRIMARY KEY, x REAL NOT NULL)")
        cur.execute("INSERT INTO one VALUES (1, 42.0)")

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="one_sqlite", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(
        SlayerDataset(
            name="one",
            source="one",
            data_source="one_sqlite",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="x", expression="x", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
    )
    engine = SlayerQueryEngine(storage=storage)

    r_samp = await engine.execute(
        SlayerQuery(population="one", metrics=[QueryMetric(metric="stddev_samp(one.x)")])
    )
    assert r_samp.data[0]["one.x_stddev_samp"] is None

    r_var_samp = await engine.execute(
        SlayerQuery(population="one", metrics=[QueryMetric(metric="var_samp(one.x)")])
    )
    assert r_var_samp.data[0]["one.x_var_samp"] is None

    r_pop = await engine.execute(
        SlayerQuery(population="one", metrics=[QueryMetric(metric="stddev_pop(one.x)")])
    )
    assert r_pop.data[0]["one.x_stddev_pop"] == 0

    r_var_pop = await engine.execute(
        SlayerQuery(population="one", metrics=[QueryMetric(metric="var_pop(one.x)")])
    )
    assert r_var_pop.data[0]["one.x_var_pop"] == 0


# ---------------------------------------------------------------------------
# Window functions in filters (single-stage)
# ---------------------------------------------------------------------------


@pytest.fixture
async def planets_env(tmp_path):
    """Planets fixture: a DatasetField.sql with `row_number() over (...)` for top-N."""
    db_path = tmp_path / "planets.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE planets (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                mass REAL NOT NULL
            )
            """
        )
        cur.executemany(
            "INSERT INTO planets VALUES (?, ?, ?)",
            [
                (1, "Mercury", 0.33),
                (2, "Venus", 4.87),
                (3, "Earth", 5.97),
                (4, "Mars", 0.642),
                (5, "Jupiter", 1898.0),
                (6, "Saturn", 568.0),
                (7, "Uranus", 86.8),
                (8, "Neptune", 102.0),
            ],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))

    await storage.save_datasource(
        DatasourceConfig(name="planets_db", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(
        SlayerDataset(
            name="planets",
            source="planets",
            data_source="planets_db",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="mass", expression="mass", datatype=DataType.FLOAT),
                DatasetField(
                    name="rn",
                    expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="row_number() over (order by mass desc)")]),
                    datatype=DataType.FLOAT,
                ),
            ], primary_key=['id'],
        )
    )
    return SlayerQueryEngine(storage=storage)


async def test_filter_on_windowed_column_sqlite(planets_env):
    """A filter on a windowed field applies outside the materialised window."""
    engine = planets_env
    query = SlayerQuery(
        population="planets",
        dimensions=["planets.name"],
        filters=["planets.rn <= 3"],
    )
    result = await engine.execute(query)
    assert {r["planets.name"] for r in result.data} == {"Jupiter", "Saturn", "Neptune"}


async def test_json_extract_case_when_matches_in_sqlite(tmp_path):
    """A derived ``DatasetField.sql`` that uses ``json_extract`` inside a CASE WHEN
    must return the expected aggregate. Pre-fix the SQLite emitter rewrites
    ``json_extract(...)`` to ``col -> '$.path'``, which returns the
    JSON-quoted form (``'"Owned"'``); CASE WHEN against the bare-string
    ``'owned'`` therefore never matches and the sum is 0.
    """
    db_path = tmp_path / "households.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            "CREATE TABLE households (id INTEGER PRIMARY KEY, socioeconomic TEXT NOT NULL)"
        )
        cur.executemany(
            "INSERT INTO households VALUES (?, ?)",
            [
                (1, '{"Tenure_Type": "Owned"}'),
                (2, '{"Tenure_Type": "Rented"}'),
                (3, '{"Tenure_Type": "Owned"}'),
            ],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="hh_sqlite", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(
        SlayerDataset(
            name="households",
            source="households",
            data_source="hh_sqlite",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="socioeconomic", expression="socioeconomic", datatype=DataType.STRING),
                DatasetField(
                    name="is_owner",
                    expression=(
                        ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="CASE LOWER(TRIM(json_extract(socioeconomic, '$.Tenure_Type'))) WHEN 'owned' THEN 1 ELSE 0 END")])
                    ),
                    datatype=DataType.FLOAT,
                ),
            ], primary_key=['id'],
        )
    )
    engine = SlayerQueryEngine(storage=storage)

    response = await engine.execute(
        SlayerQuery(
            population="households",
            metrics=[QueryMetric(metric="sum(households.is_owner)")],
        )
    )
    assert response.data[0]["households.is_owner_sum"] == 2


# ---------------------------------------------------------------------------
# Cross-dataset and local derived ``DatasetField.sql`` chaining (SQLite)
# ---------------------------------------------------------------------------


@pytest.fixture
async def derived_chain_env(tmp_path):
    """Two-table A→B fixture: B has a derived field referenced by A's
    derived fields. Used to verify recursive expansion at execution time.
    """
    db_path = tmp_path / "derived_chain.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE B (id INTEGER PRIMARY KEY, foo_raw REAL)")
        cur.execute(
            "CREATE TABLE A (id INTEGER PRIMARY KEY, bar REAL, b_id INTEGER, raw_a REAL)"
        )
        cur.executemany(
            "INSERT INTO B VALUES (?, ?)",
            [(1, 200.0), (2, 50.0)],
        )
        cur.executemany(
            "INSERT INTO A VALUES (?, ?, ?, ?)",
            [(10, 4.0, 1, 100.0), (11, 1.0, 2, 5.0)],
        )

    storage_dir = tmp_path / "storage_derived"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="ds", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(
        SlayerDataset(
            name="B",
            data_source="ds",
            source='"B"',
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="foo_raw", expression="foo_raw", datatype=DataType.FLOAT),
                DatasetField(
                    name="foo_normalized",
                    expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="foo_raw / 100.0")]),
                    datatype=DataType.FLOAT,
                ),
            ], primary_key=['id'],
        )
    )
    await storage.save_dataset(
        SlayerDataset(
            name="A",
            data_source="ds",
            source='"A"',
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="bar", expression="bar", datatype=DataType.FLOAT),
                DatasetField(name="b_id", expression="b_id", datatype=DataType.FLOAT),
                DatasetField(name="raw_a", expression="raw_a", datatype=DataType.FLOAT),
                DatasetField(
                    name="ratio_using_base",
                    expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="A.bar / B.foo_raw")]),
                    datatype=DataType.FLOAT,
                ),
                DatasetField(
                    name="ratio_using_derived",
                    expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="A.bar / B.foo_normalized")]),
                    datatype=DataType.FLOAT,
                ),
                # Local derived chain: c1 derived; c2 references c1.
                DatasetField(name="c1", expression="raw_a + 1", datatype=DataType.FLOAT),
                DatasetField(name="c2", expression="A.c1 * 2", datatype=DataType.FLOAT),
            ], primary_key=['id'],
            relationships=[DatasetRelationship(to="B", from_columns=["b_id"], to_columns=["id"])],
        )
    )
    engine = SlayerQueryEngine(storage=storage)
    yield engine
    engine_factory.reset_cache()


async def test_integration_cross_model_derived_columnsql(derived_chain_env):
    """The original repro must execute and produce the expected ratios."""
    engine = derived_chain_env
    response = await engine.execute(
        SlayerQuery(
            population="A",
            dimensions=[
                QueryDimension(field="A.id"),
                QueryDimension(field="A.ratio_using_derived"),
            ],
            order=[OrderItem(field="A.id", direction="asc")],
        )
    )
    assert response.row_count == 2
    # Row 1: bar=4.0, B.foo_normalized=2.0 → 4.0/2.0 = 2.0
    # Row 2: bar=1.0, B.foo_normalized=0.5 → 1.0/0.5 = 2.0
    assert response.data[0]["A.ratio_using_derived"] == pytest.approx(2.0)
    assert response.data[1]["A.ratio_using_derived"] == pytest.approx(2.0)


async def test_integration_local_derived_chain(derived_chain_env):
    engine = derived_chain_env
    response = await engine.execute(
        SlayerQuery(
            population="A",
            dimensions=[QueryDimension(field="A.id"), QueryDimension(field="A.c2")],
            order=[OrderItem(field="A.id", direction="asc")],
        )
    )
    # c2 = (raw_a + 1) * 2 → for raw_a=100 → 202; raw_a=5 → 12
    assert response.data[0]["A.c2"] == pytest.approx(202.0)
    assert response.data[1]["A.c2"] == pytest.approx(12.0)


# ---------------------------------------------------------------------------
# Filter-only references to derived fields whose sql crosses a
# relationship must auto-add the join (no need to also list the field in
# ``dimensions``).
# ---------------------------------------------------------------------------


@pytest.fixture
async def orders_customers_env(tmp_path):
    """orders → customers with a derived ``is_eu`` field on orders whose
    SQL references the joined customers table. Used to pin filter-only
    auto-join behavior end-to-end.
    """
    db_path = tmp_path / "orders_customers.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT)")
        cur.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER)")
        cur.executemany(
            "INSERT INTO customers VALUES (?, ?)",
            [(1, "EU"), (2, "US"), (3, "EU"), (4, "APAC")],
        )
        cur.executemany(
            "INSERT INTO orders VALUES (?, ?)",
            [(10, 1), (11, 2), (12, 1), (13, 3), (14, 4)],
        )

    storage_dir = tmp_path / "storage_oc"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="ds", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(SlayerDataset(
        name="customers", data_source="ds", source="customers",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
        ], primary_key=['id'],
    ))
    await storage.save_dataset(SlayerDataset(
        name="orders", data_source="ds", source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(
                name="is_eu",
                expression="CASE WHEN customers.region = 'EU' THEN 1 ELSE 0 END",
                datatype=DataType.FLOAT,
            ),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    ))
    engine = SlayerQueryEngine(storage=storage)
    yield engine
    engine_factory.reset_cache()


async def test_filter_on_derived_column_with_cross_table_ref_executes(
    orders_customers_env,
):
    """Filter-only reference to a bare-named derived field whose SQL
    crosses a relationship must execute end-to-end (no ``no such column`` error)
    and return the right count.
    """
    engine = orders_customers_env
    response = await engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)", alias="n")],
        filters=["orders.is_eu = 1"],
    ))
    # Orders 10, 12, 13 hit EU customers → 3 rows.
    # Explicit ``name="n"`` overrides the canonical alias, so the result
    # key is ``orders.n`` (not ``orders._count``).
    assert response.row_count == 1
    assert response.data[0]["n"] == 3


# ---------------------------------------------------------------------------
# log10 / log2 round-trip preservation (SQLite)
# ---------------------------------------------------------------------------


async def test_log10_round_trip_sqlite(tmp_path):
    """A user-written `log10(x)` expression must (a) execute correctly
    end-to-end on SQLite (via the registered `log10` UDF) and (b) appear
    verbatim as `log10(...)` in the emitted SQL — not the canonicalised
    `LOG(10, ...)` form. Same shape for `log2(x)` (which depends on the
    `log2` UDF added in this change)."""
    db_path = tmp_path / "log_round_trip.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE players (id INTEGER PRIMARY KEY, raw_score REAL NOT NULL)")
        cur.executemany(
            "INSERT INTO players VALUES (?, ?)",
            [(1, 100.0), (2, 1000.0), (3, 10000.0), (4, 8.0)],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="log_sqlite", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(
        SlayerDataset(
            name="players",
            source="players",
            data_source="log_sqlite",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="raw_score", expression="raw_score", datatype=DataType.FLOAT),
                DatasetField(name="log_score", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="log10(raw_score)")]), datatype=DataType.FLOAT),
                DatasetField(name="log2_score", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="log2(raw_score)")]), datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
    )
    engine = SlayerQueryEngine(storage=storage)

    # Numeric correctness — log10
    r10 = await engine.execute(
        SlayerQuery(population="players", metrics=[QueryMetric(metric="max(players.log_score)")])
    )
    assert r10.data[0]["players.log_score_max"] == pytest.approx(4.0)

    # Numeric correctness — log2 (8.0 → 3.0; pin against the new UDF)
    r2 = await engine.execute(
        SlayerQuery(
            population="players",
            metrics=[QueryMetric(metric="max(players.log2_score)")],
            filters=["players.raw_score == 8.0"],
        )
    )
    assert r2.data[0]["players.log2_score_max"] == pytest.approx(_math.log2(8.0))

    # SQL-shape: dry-run must contain the literal log10(...) / log2(...) form.
    dry10 = await engine.execute(
        SlayerQuery(population="players", metrics=[QueryMetric(metric="max(players.log_score)")]),
        dry_run=True,
    )
    assert dry10.sql is not None
    sql10 = dry10.sql.lower()
    assert "log10(" in sql10, (
        f"Expected literal log10(...) in emitted SQL, got:\n{dry10.sql}"
    )
    assert "log(10," not in sql10.replace(" ", ""), (
        f"Emitted SQL must not canonicalise log10(...) to LOG(10, ...):\n{dry10.sql}"
    )

    dry2 = await engine.execute(
        SlayerQuery(population="players", metrics=[QueryMetric(metric="max(players.log2_score)")]),
        dry_run=True,
    )
    assert dry2.sql is not None
    assert "log2(" in dry2.sql.lower(), (
        f"Expected literal log2(...) in emitted SQL, got:\n{dry2.sql}"
    )


async def test_dev1341_count_over_nullif_max_executes(integration_env):
    """A multistage final stage combining ``count(*)`` with another
    aggregation inside a ``nullif`` wrapper must emit clean SQL — no
    ``__aggN__`` placeholder leak — and execute successfully.
    """
    engine = integration_env

    filtered = SlayerQuery(
        name="filtered",
        population="orders",
        dimensions=[QueryDimension(field="orders.status"), QueryDimension(field="orders.amount")],
        filters=["orders.status == 'completed'"],
    )
    summary = SlayerQuery(
        population="filtered",
        metrics=[
            QueryMetric(metric="count(filtered.*)"),
            QueryMetric(metric="max(filtered.amount)"),
            QueryMetric(
                metric="count(filtered.*) / nullif(max(filtered.amount), 0)",
                alias="violation_rate",
            ),
        ],
    )

    # Dry-run first: verify no placeholder leaks into emitted SQL
    dry = await engine.execute(query=[filtered, summary], dry_run=True)
    assert "__agg" not in (dry.sql or ""), f"__aggN__ leaked into SQL:\n{dry.sql}"

    # And the query actually executes cleanly
    response = await engine.execute(query=[filtered, summary])
    assert response.row_count == 1
    row = response.data[0]
    # 3 completed orders with amounts 100, 200, 300 → count=3, max=300, ratio=0.01
    assert row["filtered._count"] == 3
    assert row["filtered.amount_max"] == pytest.approx(300.0)
    assert row["violation_rate"] == pytest.approx(3.0 / 300.0)


# ---------------------------------------------------------------------------
# Type-aware CAST emission — json_extract over JSON-stored numeric
# data must produce REAL result tuples (matching a hand-written gold using
# CAST AS REAL), not the TEXT that SQLite's json_extract returns by default.
# ---------------------------------------------------------------------------


async def test_json_extract_double_casts_to_real_in_sqlite(tmp_path):
    """A ``DatasetField(sql="json_extract(...)", type=DataType.FLOAT)`` over JSON-
    encoded numeric data must produce native float result tuples on SQLite.
    Without the cast emission, json_extract returns TEXT and the
    benchmark's tuple comparison fails (TEXT '"1.5"' != REAL 1.5).
    """
    db_path = tmp_path / "blobs.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            "CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)"
        )
        cur.executemany(
            "INSERT INTO blobs VALUES (?, ?)",
            [
                (1, '{"score": 1.5}'),
                (2, '{"score": 2.5}'),
                (3, '{"score": 3.0}'),
            ],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="blob_sqlite", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(
        SlayerDataset(
            name="blobs",
            source="blobs",
            data_source="blob_sqlite",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(
                    name="score",
                    expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="json_extract(payload, '$.score')")]),
                    datatype=DataType.FLOAT,
                ),
            ], primary_key=['id'],
        )
    )
    engine = SlayerQueryEngine(storage=storage)

    query = SlayerQuery(
        population="blobs",
        metrics=[QueryMetric(metric="sum(blobs.score)")],
    )
    response = await engine.execute(query)
    total = response.data[0]["blobs.score_sum"]
    # With CAST AS REAL the SUM is a native float; without it, json_extract
    # returns TEXT and SUM coerces but emits a different type that breaks
    # the BIRD-Interact tuple comparator.
    assert isinstance(total, float)
    assert total == pytest.approx(7.0)

    # Pin CAST emission directly: a dry-run round-trip through the SQL
    # generator must produce a CAST(... AS REAL). SQLite's json_extract
    # already returns numerics on this fixture, so the runtime assertions
    # above pass with or without the CAST — the dry-run check is what
    # actually fails if the CAST emission regresses.
    dry = await engine.execute(query, dry_run=True)
    sql_lower = dry.sql.lower() if dry.sql else ""
    assert "cast(" in sql_lower
    assert "real" in sql_lower

    # Hand-written gold using CAST AS REAL produces the same value.
    with transaction(str(db_path)) as gold_conn:
        gold = gold_conn.execute(
            "SELECT SUM(CAST(json_extract(payload, '$.score') AS REAL)) FROM blobs"
        ).fetchone()[0]
        assert total == pytest.approx(gold)


async def test_dense_rank_partition_by_customer_executes(integration_env):
    """dense_rank with partition_by= must execute on SQLite and produce
    per-partition ranks.

    The integration_env has 6 orders across 3 customers and 3 months. We rank
    each customer's monthly revenue from highest to lowest within that customer.
    """
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.customer_id")],
        time_dimensions=[
            TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)
        ],
        metrics=[
            QueryMetric(metric="sum(orders.amount)"),
            QueryMetric(
                metric="dense_rank(sum(orders.amount), partition_by=orders.customer_id, direction='desc')",
                alias="amt_rank",
            ),
        ],
        order=[
            OrderItem(field="orders.customer_id", direction="asc"),
            OrderItem(field="amt_rank", direction="asc"),
        ],
    )
    response = await engine.execute(query)

    by_customer: dict = {}
    for row in response.data:
        cid = row["orders.customer_id"]
        by_customer.setdefault(cid, []).append(
            (row["amt_rank"], row["orders.amount_sum"])
        )

    # Each customer's ranks must start at 1 and be monotonically non-decreasing,
    # ordered by amount DESC within the partition.
    for cid, ranks in by_customer.items():
        assert ranks[0][0] == 1, f"customer {cid} should have rank 1 first, got {ranks}"
        amounts = [a for _, a in ranks]
        assert amounts == sorted(amounts, reverse=True), (
            f"customer {cid} amounts not in DESC order: {ranks}"
        )



# ---------------------------------------------------------------------------
# Semantic search end-to-end on SQLite
# ---------------------------------------------------------------------------


@pytest.fixture
async def search_env(tmp_path):
    """SQLite + storage with two datasets ingested through the live
    ``ingest_datasource_idempotent`` path so every field gets a real
    ``DatasetField.sampled`` snapshot, plus one seeded memory tagged on
    ``test_sqlite.orders`` for the entity-channel test."""
    db_path = tmp_path / "search.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE customers (
                id INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                region TEXT NOT NULL
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY,
                status TEXT NOT NULL,
                amount REAL NOT NULL,
                customer_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                FOREIGN KEY (customer_id) REFERENCES customers(id)
            )
            """
        )
        cur.executemany(
            "INSERT INTO customers VALUES (?, ?, ?)",
            [
                (1, "Alice", "US"),
                (2, "Bob", "EU"),
                (3, "Charlie", "US"),
            ],
        )
        cur.executemany(
            "INSERT INTO orders VALUES (?, ?, ?, ?, ?)",
            [
                (1, "completed", 100.0, 1, "2025-01-15"),
                (2, "completed", 200.0, 2, "2025-01-20"),
                (3, "pending", 50.0, 1, "2025-02-10"),
                (4, "cancelled", 75.0, 3, "2025-02-15"),
                (5, "completed", 300.0, 2, "2025-03-05"),
                (6, "pending", 25.0, 3, "2025-03-20"),
            ],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    datasource = DatasourceConfig(
        name="test_sqlite", type="sqlite", database=str(db_path),
    )
    await storage.save_datasource(datasource)

    engine = SlayerQueryEngine(storage=storage)
    # Live ingest — populates DatasetField.sampled on every non-pk field via the
    # production code path.
    await ingest_datasource_idempotent(datasource=datasource, storage=storage, client=engine.client_for(datasource))

    await storage.save_memory(
        learning="orders.amount is gross of refunds.",
        entities=["test_sqlite.orders"],
    )

    return engine, storage


async def test_refresh_samples_populates_sampled(search_env: tuple[SlayerQueryEngine, StorageBackend]):
    """Ingest no longer profiles fields (samples are lazy). An explicit
    ``refresh-samples`` pass writes ``DatasetField.sampled`` for every non-pk
    field. Categorical and numeric fields get different formats —
    spot-check one of each."""
    engine, storage = search_env
    # After ingest alone, samples are unpopulated.
    orders = await storage.get_dataset("orders", data_source="test_sqlite")
    assert orders is not None
    assert next(c for c in orders.fields if c.name == "status").sampled is None

    # Explicit refresh populates them.
    errors = await refresh_all_table_backed_sampled(
        engine=engine, storage=storage, data_source="test_sqlite",
    )
    assert errors == [], f"Unexpected refresh errors: {errors}"

    orders = await storage.get_dataset("orders", data_source="test_sqlite")
    assert orders is not None
    customers = await storage.get_dataset("customers", data_source="test_sqlite")
    assert customers is not None
    for model in (orders, customers):
        for col in model.fields:
            if col.name in model.primary_key or col.hidden:
                continue
            assert col.sampled is not None, (
                f"{model.name}.{col.name} sampled was not populated by refresh"
            )

    status = next(c for c in orders.fields if c.name == "status")
    assert status.sampled is not None
    assert "completed" in status.sampled
    assert "pending" in status.sampled
    assert "cancelled" in status.sampled

    amount = next(c for c in orders.fields if c.name == "amount")
    # Numeric fields surface as "<min> .. <max>".
    assert amount.sampled is not None
    assert ".." in amount.sampled


async def test_search_question_finds_column(search_env):
    """``search(question="amount")`` returns a field hit pointing at
    one of the seeded ``amount``-named fields."""
    _engine, storage = search_env
    response = await SearchService(storage=storage).search(
        question="amount",
        max_results=20,
    )
    column_hits = [h for h in response.results if h.kind == "field"]
    assert column_hits, (
        "expected at least one field hit; got results="
        f"{[(h.id, h.kind) for h in response.results]}"
    )
    # The question is "amount" — only ``*.amount`` fields are
    # acceptable. Accepting any field hit (e.g. ``customers.region``)
    # would mask a relevance regression in the search ranker.
    assert any(h.id.endswith(".amount") for h in column_hits), (
        "expected an `.amount` field hit; got field hits="
        f"{[h.id for h in column_hits]}"
    )


async def test_search_entity_filter_finds_memory(search_env):
    """``search(entities=["test_sqlite.orders"])`` returns the seeded
    memory with ``matched_entities`` listing the orders canonical id."""
    _engine, storage = search_env
    # Opt out of compact-by-default — this test pins the full
    # learning body in ``hit.text``.
    response = await SearchService(storage=storage).search(
        entities=["test_sqlite.orders"],
        max_results=10,
        compact=False,
    )
    memory_hits = [h for h in response.results if h.kind == "memory"]
    assert len(memory_hits) >= 1
    hit = memory_hits[0]
    assert "test_sqlite.orders" in hit.matched_entities
    assert "refunds" in hit.text


async def test_search_edit_model_filter_refreshes_sampled(search_env: tuple[SlayerQueryEngine, StorageBackend]):
    """A dataset-level mutation (``SlayerDataset.filters``) triggers
    ``handle_edit_refresh(model_level_change=True)`` which re-profiles
    every field. After the mutation, every field still has a
    ``sampled`` snapshot."""
    engine, storage = search_env
    orders_before = await storage.get_dataset("orders", data_source="test_sqlite")
    assert orders_before is not None
    before_sampled = {c.name: c.sampled for c in orders_before.fields}

    orders_before.filters = ["status != 'cancelled'"]
    await storage.save_dataset(orders_before)

    errors = await handle_edit_refresh(
        engine=engine,
        storage=storage,
        data_source="test_sqlite",
        dataset_name="orders",
        changed_fields=set(),
        dataset_level_change=True,
    )
    assert errors == []

    orders_after = await storage.get_dataset("orders", data_source="test_sqlite")
    assert orders_after is not None
    for col in orders_after.fields:
        if col.name in orders_after.primary_key or col.hidden:
            continue
        assert col.sampled is not None, (
            f"orders.{col.name} sampled was cleared without repopulation"
        )

    status_after = next(c for c in orders_after.fields if c.name == "status")
    # The filter excludes 'cancelled', so the new sampled snapshot must
    # not list it.
    assert status_after.sampled is not None
    assert "cancelled" not in status_after.sampled
    assert before_sampled["status"] != status_after.sampled


# ---------------------------------------------------------------------------
# Mode A SQL filter end-to-end via parse_sql_predicate
# ---------------------------------------------------------------------------


async def _setup_items_db(tmp_path) -> YAMLStorage:
    """Build the shared SQLite ``items`` table + storage used by the
    ``lower(...)`` filter tests below."""
    db_path = tmp_path / "ds.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, status TEXT NOT NULL, amount REAL NOT NULL)")
        cur.executemany(
            "INSERT INTO items VALUES (?, ?, ?)",
            [(1, "Active", 10.0), (2, "ACTIVE", 20.0), (3, "inactive", 5.0), (4, "active", 30.0)],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(name="ds", type="sqlite", database=str(db_path)))
    return storage


async def test_model_filter_with_lower_function_runs(tmp_path):
    """Mode A: ``SlayerDataset.filters`` with arbitrary SQL function call
    (``lower(...)``) must execute end-to-end against SQLite. Previously
    the engine raised ``Unknown filter function 'lower'`` at
    enrichment time."""
    storage = await _setup_items_db(tmp_path)

    model = SlayerDataset(
        name="items",
        source="items",
        data_source="ds",
        filters=["lower(status) = 'active'"],
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    await storage.save_dataset(model)

    engine = SlayerQueryEngine(storage=storage)
    response = await engine.execute(
        SlayerQuery(population="items", metrics=[QueryMetric(metric="count(items.*)")])
    )
    # Three rows match: "Active", "ACTIVE", "active" (case-folded match for "active").
    assert response.data[0]["items._count"] == 3


async def test_column_filter_with_lower_function_runs(tmp_path):
    """Mode A: ``DatasetField.filter`` with ``lower(...)`` runs end-to-end as a
    CASE-WHEN metric-level filter against SQLite."""
    storage = await _setup_items_db(tmp_path)

    model = SlayerDataset(
        name="items",
        source="items",
        data_source="ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(
                name="active_amount",
                expression="amount",
                filter="lower(status) = 'active'",
                datatype=DataType.FLOAT,
            ),
        ], primary_key=['id'],
    )
    await storage.save_dataset(model)

    engine = SlayerQueryEngine(storage=storage)
    response = await engine.execute(
        SlayerQuery(population="items", metrics=[QueryMetric(metric="sum(items.active_amount)")])
    )
    # Active rows total: 10 + 20 + 30 = 60
    assert response.data[0]["items.active_amount_sum"] == pytest.approx(60.0)


async def test_model_filter_with_double_underscore_join_path_runs(tmp_path):
    """Mode A: ``SlayerDataset.filters`` with a ``__``-delimited relationship path
    (``customers__regions.name = 'EU'``) must drive the join planner
    correctly so the filter is applied against the joined table."""
    db_path = tmp_path / "ds.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE regions (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        cur.execute(
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, region_id INTEGER NOT NULL,"
            " FOREIGN KEY(region_id) REFERENCES regions(id))"
        )
        cur.execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, amount REAL NOT NULL,"
            " FOREIGN KEY(customer_id) REFERENCES customers(id))"
        )
        cur.executemany("INSERT INTO regions VALUES (?, ?)", [(1, "US"), (2, "EU")])
        cur.executemany("INSERT INTO customers VALUES (?, ?)", [(1, 1), (2, 2), (3, 1)])
        cur.executemany(
            "INSERT INTO orders VALUES (?, ?, ?)",
            [(1, 1, 100.0), (2, 2, 50.0), (3, 3, 75.0), (4, 2, 25.0)],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(name="ds", type="sqlite", database=str(db_path)))

    regions_model = SlayerDataset(
        name="regions",
        source="regions",
        data_source="ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
        ], primary_key=['id'],
    )
    customers_model = SlayerDataset(
        name="customers",
        source="customers",
        data_source="ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="region_id", expression="region_id", datatype=DataType.INTEGER),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
    )
    orders_model = SlayerDataset(
        name="orders",
        source="orders",
        data_source="ds",
        # Mode A SQL filter with __-delimited relationship path through customers→regions.
        filters=["customers.regions.name = 'EU'"],
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )
    await storage.save_dataset(regions_model)
    await storage.save_dataset(customers_model)
    await storage.save_dataset(orders_model)

    engine = SlayerQueryEngine(storage=storage)
    response = await engine.execute(
        SlayerQuery(population="orders", metrics=[QueryMetric(metric="count(orders.*)")])
    )
    # Customers in EU: id=2 only. Their orders: id=2 (amount 50) and id=4 (amount 25) = 2 orders.
    assert response.data[0]["orders._count"] == 2


async def test_model_filter_with_json_extract_runs(tmp_path):
    """Mode A: ``SlayerDataset.filters`` with ``json_extract(...)`` (a SQLite
    built-in function) executes end-to-end. Previously this raised
    ``Unknown filter function 'json_extract'`` at enrichment time."""
    db_path = tmp_path / "ds.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, metadata TEXT NOT NULL, amount REAL NOT NULL)"
        )
        cur.executemany(
            "INSERT INTO items VALUES (?, ?, ?)",
            [
                (1, '{"active": 1}', 10.0),
                (2, '{"active": 0}', 20.0),
                (3, '{"active": 1}', 30.0),
            ],
        )

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(name="ds", type="sqlite", database=str(db_path)))

    model = SlayerDataset(
        name="items",
        source="items",
        data_source="ds",
        filters=["json_extract(metadata, '$.active') = 1"],
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="metadata", expression="metadata", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    await storage.save_dataset(model)

    engine = SlayerQueryEngine(storage=storage)
    response = await engine.execute(
        SlayerQuery(population="items", metrics=[QueryMetric(metric="count(items.*)")])
    )
    # Two rows have active=1.
    assert response.data[0]["items._count"] == 2



async def test_query_filter_with_lower_function_runs(integration_env):
    """``SlayerQuery.filters`` accepts ``lower(...)`` via SCALAR_PASSTHROUGH
    and matches case-insensitively at runtime."""
    engine = integration_env

    # The integration_env's ``orders`` table has statuses
    # ``completed`` / ``pending`` / ``cancelled`` (lowercase). The
    # filter folds and compares against ``completed`` to confirm it
    # actually goes through the engine, not just round-trip.
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["lower(orders.status) = 'completed'"],
    )
    response = await engine.execute(query)
    assert response.data[0]["orders._count"] == 3


async def test_query_filter_with_replace_runs(integration_env):
    """``replace(...)`` in a ``SlayerQuery.filters`` predicate
    runs end-to-end on SQLite. Pre-fix, ``sqlglot.parse_one`` falls back
    to a ``Command`` (REPLACE INTO) parse and the emitted SQL is
    malformed; ``SQLGenerator._parse_predicate`` wraps in SELECT
    context to dodge it."""
    engine = integration_env

    # Replace any commas in `status` with empty string. None of the
    # statuses contain commas, so this is identity — match `completed`.
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="count(orders.*)")],
        filters=["replace(orders.status, ',', '') = 'completed'"],
    )
    response = await engine.execute(query)
    assert response.data[0]["orders._count"] == 3


async def test_filter_renamed_measure_colon_syntax(integration_env):
    """Filter on the raw colon-syntax expression must resolve to the
    user alias when the metric is renamed on the same node. Without the
    fix the query fails at execution time (column-not-found on the inner
    SELECT). With the fix it executes correctly as HAVING on the aggregate.
    """
    engine = integration_env

    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
        metrics=[
            QueryMetric(metric="count_distinct(orders.customer_id)", alias="num_customers"),
        ],
        filters=["count_distinct(orders.customer_id) >= 2"],
    )
    response = await engine.execute(query)

    # Test data: completed=3 orders / 2 customers; pending=2 orders / 2
    # customers; cancelled=1 order / 1 customer. With the >= 2 cutoff only
    # completed and pending survive.
    surviving = {row["orders.status"]: row["num_customers"] for row in response.data}
    assert surviving == {"completed": 2, "pending": 2}, (
        f"unexpected rows from renamed-metric HAVING filter: {response.data}"
    )


async def test_dev1501_order_by_two_last_with_different_time_cols(tmp_path):
    """ORDER BY two ``last()`` aggregates over
    different explicit time fields must execute end-to-end against real
    SQLite and return rows ordered by the correct distinct rank keys
    (no dangling ``_last_rn``, no collapsed ranks). Uses a tied primary
    rank so the secondary ASC tie-break actually engages.
    """

    db_path = tmp_path / "dev1501.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY,
                status TEXT NOT NULL,
                amount REAL NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        # Per-group last(created_at) is tied at 50 across A and B; the
        # secondary ORDER BY last(updated_at) ASC must break the tie with
        # B (10) before A (99). The expected order intentionally CONTRADICTS
        # natural alphabetical status ordering so a silently-dropped secondary
        # ORDER BY would surface as a test failure.
        rows = [
            # Status A: last(created_at)=50, last(updated_at)=99.
            (1, "A", 50.0, "2025-03-01", "2025-01-01"),
            (2, "A", 99.0, "2025-02-01", "2025-04-01"),
            # Status B: last(created_at)=50 (tied), last(updated_at)=10.
            (3, "B", 50.0, "2025-03-01", "2025-02-01"),
            (4, "B", 10.0, "2025-01-15", "2025-04-01"),
        ]
        cur.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", rows)

    storage_dir = tmp_path / "storage_dev1501"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="dev1501_sqlite", type="sqlite", database=str(db_path))
    )
    orders_model = SlayerDataset(
        name="orders", source="orders", data_source="dev1501_sqlite",
        # Intentionally no default_time_dimension — exercises the
        # no-default + explicit-time-arg branch end-to-end.
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(name="updated_at", expression="updated_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
    )
    await storage.save_dataset(orders_model)
    engine = SlayerQueryEngine(storage=storage)

    query = SlayerQuery.model_validate({
        "population": "orders",
        "metrics": ["count(orders.*)"],
        "dimensions": [QueryDimension(field="orders.status")],
        "order": [
            OrderItem.model_validate({"field": "last(orders.amount, orders.created_at)", "direction": "desc"}),
            OrderItem.model_validate({"field": "last(orders.amount, orders.updated_at)", "direction": "asc"}),
        ],
    })
    response: SlayerResponse = await engine.execute(query)

    # Hidden materialised aliases must not leak into result columns.
    assert set(response.columns) == {"orders.status", "orders._count"}, (
        f"Hidden last() aliases leaked: {response.columns!r}"
    )
    # Two rows, both count 2; B before A because primary lc is tied (50)
    # and secondary lu ASC puts B (lu=10) before A (lu=99). Expected order
    # contradicts natural alphabetical so any drop of the secondary key fails.
    assert len(response.data) == 2, response.data
    assert response.data[0]["orders.status"] == "B", response.data
    assert response.data[1]["orders.status"] == "A", response.data
    assert response.data[0]["orders._count"] == 2, response.data
    assert response.data[1]["orders._count"] == 2, response.data


# ---------------------------------------------------------------------------
# Metric-source DatasetField.sql with __-delimited path alias must
# (a) execute end-to-end on SQLite (no `no such column` error from a
# missing JOIN) and (b) return the right cardinality.
# ---------------------------------------------------------------------------


async def test_measure_source_sql_with_path_alias_executes_sqlite(tmp_path):
    """orders → customers → regions chain; a derived field on orders
    references the deep ``customers__regions.population`` path. The
    typed pipeline must pull both LEFT JOINs so the aggregate evaluates
    against real columns.
    """
    db_path = tmp_path / "orders_customers_regions.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute("CREATE TABLE regions (id INTEGER PRIMARY KEY, population REAL)")
        cur.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, region_id INTEGER)")
        cur.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER)")
        cur.executemany(
            "INSERT INTO regions VALUES (?, ?)",
            [(1, 100.0), (2, 50.0)],
        )
        cur.executemany(
            "INSERT INTO customers VALUES (?, ?)",
            # 3 customers; 2 in region 1 (pop 100), 1 in region 2 (pop 50).
            [(1, 1), (2, 1), (3, 2)],
        )
        cur.executemany(
            "INSERT INTO orders VALUES (?, ?)",
            # 4 orders: 2 by customer 1 (region 1), 1 by customer 2 (region 1),
            # 1 by customer 3 (region 2).
            [(10, 1), (11, 1), (12, 2), (13, 3)],
        )

    storage_dir = tmp_path / "storage_ocr"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(
        DatasourceConfig(name="ds", type="sqlite", database=str(db_path))
    )
    await storage.save_dataset(SlayerDataset(
        name="regions", data_source="ds", source="regions",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="population", expression="population", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    ))
    await storage.save_dataset(SlayerDataset(
        name="customers", data_source="ds", source="customers",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="region_id", expression="region_id", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
    ))
    await storage.save_dataset(SlayerDataset(
        name="orders", data_source="ds", source="orders",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(
                name="region_pop",
                expression="customers.regions.population",
                datatype=DataType.FLOAT,
            ),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    ))
    engine = SlayerQueryEngine(storage=storage)

    # SUM over per-order region populations:
    #   order 10 → customer 1 → region 1 (100)
    #   order 11 → customer 1 → region 1 (100)
    #   order 12 → customer 2 → region 1 (100)
    #   order 13 → customer 3 → region 2 (50)
    # Total: 350.
    response = await engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="sum(orders.region_pop)")],
    ))
    assert response.row_count == 1
    assert response.data[0]["orders.region_pop_sum"] == pytest.approx(350.0), (
        f"expected SUM=350 over per-order regions, got "
        f"{response.data[0].get('orders.region_pop_sum')!r}; row: "
        f"{response.data[0]!r}"
    )
    engine_factory.reset_cache()
# ---------------------------------------------------------------------------
# End-to-end SQLite affinity probe — vaccine-style fixture.
#
# Reproduces the vaccine_3 failure mode: a column declared
# ``INTEGER`` storing mostly REAL values. Pre-fix, the auto-ingested
# DatasetField.datatype=Integer propagates through downstream SQL generation and produces
# AVG values ~0 instead of ~0.9. Post-fix, the affinity probe widens to
# DOUBLE at ingest time and the AVG is correct.
# ---------------------------------------------------------------------------


async def test_sqlite_mixed_real_int_ingest_query_no_truncation(tmp_path):
    """End-to-end vaccine-style: ingest a SQLite DB whose INTEGER-declared
    column actually stores REAL values, then run a SUM/AVG metric and
    confirm the result reflects the REAL values (not zero-truncated)."""
    db_path = tmp_path / "vaccine.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            "CREATE TABLE sensordata ("
            "  id INTEGER PRIMARY KEY,"
            "  tempstabidx INTEGER"  # declared INTEGER affinity
            ")"
        )
        # 3 INT rows + 9 REAL rows. AVG of the actual stored values is
        # (1+2+3 + 0.99+0.943+0.969+0.85+0.92+0.91+0.83+0.96+0.88) / 12 ≈ 1.10.
        rows = [
            (1, 1), (2, 2), (3, 3),
            (4, 0.99), (5, 0.943), (6, 0.969),
            (7, 0.85), (8, 0.92), (9, 0.91),
            (10, 0.83), (11, 0.96), (12, 0.88),
        ]
        for r in rows:
            cur.execute("INSERT INTO sensordata VALUES (?, ?)", r)

    storage = YAMLStorage(base_dir=str(tmp_path / "storage"))
    ds = DatasourceConfig(name="vac", type="sqlite", database=str(db_path))
    await storage.save_datasource(ds)
    engine = SlayerQueryEngine(storage=storage)
    await ingest_datasource_idempotent(datasource=ds, storage=storage, client=engine.client_for(ds))

    # Persisted dataset carries DatasetField.datatype=Float for tempstabidx.
    persisted = await storage.get_dataset("sensordata", data_source="vac")
    col = next(c for c in persisted.fields if c.name == "tempstabidx")
    assert col.datatype is DataType.FLOAT

    # AVG query — the canonical AVG result should be ~1.10 (the mean of
    # the actual stored values), not zero-truncated to ~0.
    query = SlayerQuery(
        population="sensordata",
        metrics=[
            QueryMetric(metric="avg(sensordata.tempstabidx)", alias="avg_temp"),
        ],
    )
    response = await engine.execute(query)
    assert len(response.data) == 1
    avg = response.data[0]["avg_temp"]
    assert avg > 0.5, (
        f"AVG was zero-truncated ({avg!r}); the probe should have widened "
        f"tempstabidx to DOUBLE so SUM/AVG run over REAL storage"
    )


@pytest.fixture
async def composite_score_env(tmp_path) -> SlayerQueryEngine:
    """A dataset whose ``DatasetField.sql`` is a multi-term
    arithmetic expression. Used by both the WHERE-side and HAVING-side
    paren-wrap integration tests.
    """
    db_path = tmp_path / "score.db"
    with transaction(str(db_path)) as conn:
        cur = conn.cursor()
        cur.execute(
            "CREATE TABLE entities (id INTEGER PRIMARY KEY, a REAL, b REAL, c REAL, d REAL)"
        )
        rows = [
            # Two rows engineered so that the weighted-sum semantics and the
            # "compare binds to last term" misreading would return different
            # row sets — defending against precedence regression even on
            # dialects that handle the unparenthesised form correctly today.
            (1, 10.0, 10.0, 10.0, 10.0),  # weighted sum = 10 → passes > 7
            (2, 0.0, 0.0, 0.0, 5.0),      # weighted sum = 1 → fails > 7
        ]
        cur.executemany("INSERT INTO entities VALUES (?, ?, ?, ?, ?)", rows)

    storage_dir = tmp_path / "storage"
    storage_dir.mkdir()
    storage = YAMLStorage(base_dir=str(storage_dir))
    await storage.save_datasource(DatasourceConfig(
        name="score_sqlite", type="sqlite", database=str(db_path),
    ))
    # Build the fields list via a small helper so the unit-test-side
    # equivalent (``_build_score_model_dev1539``) and this fixture
    # don't duplicate the field-list boilerplate (Sonar
    # ``new_duplicated_lines_density``). Score body is the canonical
    # multi-term arithmetic shape from the bug report.
    bare_cols = [DatasetField(name=n, expression=n, datatype=DataType.FLOAT) for n in ("a", "b", "c", "d")]
    model = SlayerDataset(
        name="entities",
        source="entities",
        data_source="score_sqlite",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            *bare_cols,
            DatasetField(
                name="score",
                expression="a * 0.4 + b * 0.3 + c * 0.1 + d * 0.2",
                datatype=DataType.FLOAT,
            ),
        ], primary_key=['id'],
    )
    await storage.save_dataset(model)
    return SlayerQueryEngine(storage=storage)


async def test_dev1539_where_multiterm_filter_emits_outer_parens(composite_score_env):
    """The SQL emitted for a filter on a multi-term DatasetField.sql
    must wrap the inlined arithmetic expression in outer parens.

    Asserts both:

    * Row-set correctness — only the row whose weighted sum truly
      exceeds the threshold survives. Even where standard SQL precedence
      handles the unparenthesised form correctly, this row count is the
      ground truth.
    * Emitted SQL shape — ``last_sql`` contains explicit parens around
      the multi-term LHS of the comparator. This is what catches a
      future regression where someone strips the wrap thinking the
      generator's output is "already correct".
    """
    engine = composite_score_env

    # First, the executable shape — confirms semantic correctness.
    query = SlayerQuery(
        population="entities",
        dimensions=[QueryDimension(field="entities.id")],
        filters=["entities.score > 7"],
    )
    response = await engine.execute(query)
    surviving_ids = {row["entities.id"] for row in response.data}
    assert surviving_ids == {1}, (
        f"Expected only row id=1 (weighted_sum=10 > 7); got {surviving_ids}"
    )

    # Then, the SQL-shape assertion via dry_run.
    dry = await engine.execute(query, dry_run=True)
    assert dry.sql is not None
    norm = " ".join(dry.sql.split())
    # The multi-term LHS of `> 7` must be enclosed so the comparator binds to
    # the whole arithmetic sum. The typed pipeline qualifies the refs and
    # encloses the derived expression in its type CAST — precedence-safe.
    # Single bounded quantifier (`[^)]+`) avoids the S5852 backtracking shape.
    m = re.search(r"CAST\(\s*entities\.a \* 0\.4[^)]+\)\s*>\s*7", norm)
    assert m is not None, (
        f"Expected the multi-term derived LHS enclosed before `> 7`; "
        f"got:\n{dry.sql}"
    )
    # All four weighted terms must survive inside the enclosed LHS (CodeRabbit) —
    # plain substring checks keep the S5852-safe single-quantifier regex shape.
    for _term in ("entities.a", "entities.b", "entities.c", "entities.d"):
        assert _term in m.group(0), (
            f"Expected weighted term {_term} inside the enclosed LHS; got:\n{dry.sql}"
        )


async def test_dev1539_having_multiterm_measure_emits_outer_parens(composite_score_env: SlayerQueryEngine):
    """HAVING-side: when a custom multi-term aggregation is
    referenced by name in a HAVING filter, the substituted SQL must be
    wrapped in outer parens before the comparator.
    """
    # We piggy-back on the entities fixture but use a multi-term custom
    # aggregation (``SUM({value} * {weight}) / NULLIF(SUM({weight}), 0)``)
    # so the substituted ``agg_sql`` is a Binary at the AST root.
    engine = composite_score_env
    # Re-fetch and edit the dataset to add the custom aggregation.
    model = await engine.storage.get_dataset("entities", data_source="score_sqlite")
    assert model is not None
    model.aggregations = [
        Aggregation(
            name="wavg",
            expression="SUM({value} * {weight}) / NULLIF(SUM({weight}), 0)",
            params=[AggregationParam(name="weight", sql="d")],
        ),
    ]
    await engine.storage.save_dataset(model)

    query = SlayerQuery(
        population="entities",
        dimensions=[QueryDimension(field="entities.id")],
        metrics=[QueryMetric(metric="wavg(entities.a)", alias="wavg_a")],
        filters=["wavg_a > 0"],
    )
    response = await engine.execute(query)
    # Row 1: SUM(10*10)/NULLIF(SUM(10),0) = 100/10 = 10 > 0 ✓
    # Row 2: SUM(0*5)/NULLIF(SUM(5),0)   = 0/5 = 0   not > 0 ✗
    surviving_ids = {row["entities.id"] for row in response.data}
    assert surviving_ids == {1}, (
        f"Expected only row id=1 (wavg=10 > 0); got {surviving_ids}"
    )

    dry = await engine.execute(query, dry_run=True)
    assert dry.sql is not None
    norm = " ".join(dry.sql.split())
    assert "HAVING" in norm
    having = norm.split("HAVING", 1)[1].strip()
    # The substituted multi-term ``SUM(...) / NULLIF(SUM(...))`` must
    # be wrapped before ``> 0``. Anchor on positional checks (mirror
    # of the strengthened unit-side assertion) rather than substring
    # containment: ``"(SUM(" in having`` would otherwise also match
    # the inner ``NULLIF(SUM(`` and the assertion would silently pass
    # on the un-wrapped regression shape.
    gt_index = having.find(" > 0")
    assert gt_index > 0, (
        f"HAVING must end with `... > 0`; got:\n{having}"
    )
    assert having[gt_index - 1] == ")", (
        f"Expected `)` immediately before `> 0` (the outer wrap's "
        f"closer); got char {having[gt_index - 1]!r} in:\n{having}"
    )
    assert having.startswith("("), (
        f"Expected HAVING body to start with `(` (outer wrap); got:\n{having}"
    )
    assert "SUM(" in having.upper(), (
        f"Expected HAVING body to combine SUM/NULLIF via `/`; got:\n{having}"
    )
    assert "/" in having, (
        f"Expected HAVING body to combine SUM/NULLIF via `/`; got:\n{having}"
    )
    assert "NULLIF" in having.upper(), (
        f"Expected HAVING body to combine SUM/NULLIF via `/`; got:\n{having}"
    )


# ---------------------------------------------------------------------------
# round()/abs() execution + aggregation-alias healing (SQLite)
# ---------------------------------------------------------------------------


async def test_round_two_args_executes(integration_env):
    """round(expr, ndigits) compiles and rounds the value."""
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="round(sum(orders.total_amount) / 7.0, 2)", alias="r")],
    )
    response = await engine.execute(query)
    assert response.data[0]["r"] == pytest.approx(107.14)


async def test_round_zero_ndigits_executes(integration_env):
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="round(sum(orders.total_amount) / 7.0, 0)", alias="r")],
    )
    response = await engine.execute(query)
    assert response.data[0]["r"] == pytest.approx(107.0)


async def test_abs_executes(integration_env):
    """abs(expr) compiles and returns the magnitude."""
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="abs(sum(orders.total_amount) - 1000.0)", alias="a")],
    )
    response = await engine.execute(query)
    assert response.data[0]["a"] == pytest.approx(250.0)


async def test_count_distinct_alias_executes(integration_env):
    """``countd(status)`` heals to count_distinct and executes."""
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="countd(orders.status)")],
    )
    response = await engine.execute(query)
    # completed / pending / cancelled → 3 distinct statuses.
    assert response.data[0]["orders.status_count_distinct"] == 3


async def test_stddev_alias_maps_to_sample_variant(integration_env):
    """``stddev(amount)`` heals to stddev_samp (sample, not population)."""
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="stddev(orders.amount)")],
    )
    response = await engine.execute(query)
    # Sample stddev of [100,200,50,75,300,25] = sqrt(55000/5) ≈ 104.88
    # (population variant would be sqrt(55000/6) ≈ 95.74).
    assert response.data[0]["orders.amount_stddev_samp"] == pytest.approx(104.88, abs=0.1)


async def test_round_over_bare_measure_raises(integration_env):
    """A bare (non-aggregated) metric inside round is rejected, not leaked."""
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="round(orders.amount, 2)", alias="r")],
    )
    with pytest.raises(ValueError, match="needs an aggregation inside an expression"):
        await engine.execute(query)


async def test_abs_over_bare_measure_raises(integration_env):
    """Same guard for abs — a bare metric inside abs is rejected."""
    engine = integration_env
    query = SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="abs(orders.amount)", alias="a")],
    )
    with pytest.raises(ValueError, match="needs an aggregation inside an expression"):
        await engine.execute(query)
