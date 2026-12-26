"""The DuckDB family's check mixins: each suite subclasses them and defines a module-scoped ``family`` provider."""

from __future__ import annotations

import math
import statistics
from pathlib import Path
from typing import Any, ClassVar

import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, TimeGranularity
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from slayer.live_schema.schema_drift import DriftReportEntry, EditDatasetDelete, WholeDatasetDelete
from slayer.storage.yaml_storage import YAMLStorage
from tests._duckdb_family import FamilyProvider, family_storage, fresh_namespace, insert


# --------------------------------------------------------------------------- #
# Seeded customers/orders (shared by the query, median and stat checks)
# --------------------------------------------------------------------------- #
def _shop_storage(family: FamilyProvider, namespace: str, base: Path) -> YAMLStorage:
    family.run(namespace, [
        """
        CREATE TABLE customers (
            id INTEGER PRIMARY KEY,
            name VARCHAR NOT NULL,
            region VARCHAR NOT NULL
        )
        """,
        """
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            status VARCHAR NOT NULL,
            amount DECIMAL(10,2) NOT NULL,
            customer_id INTEGER REFERENCES customers(id),
            created_at TIMESTAMP NOT NULL
        )
        """,
        insert("customers", [(1, "Acme Corp", "US"), (2, "Globex", "EU"), (3, "Initech", "US")]),
        insert("orders", [
            (1, "completed", 100, 1, "2024-01-15 10:00:00"),
            (2, "completed", 200, 1, "2024-01-20 11:00:00"),
            (3, "pending", 50, 2, "2024-02-10 09:00:00"),
            (4, "completed", 150, 2, "2024-02-15 14:00:00"),
            (5, "cancelled", 75, 3, "2024-03-01 08:00:00"),
            (6, "pending", 300, 3, "2024-03-10 16:00:00"),
        ]),
    ])
    orders_model = SlayerDataset(
        name="orders",
        source="orders",
        data_source="testduckdb",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),

            DatasetField(name="total", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="avg_amount", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    customers_model = SlayerDataset(
        name="customers",
        source="customers",
        data_source="testduckdb",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),

        ], primary_key=['id'],
    )
    return family_storage(family, namespace, base / "storage", name="testduckdb",
                          datasets=[orders_model, customers_model])


class _ShopEnv:
    """The seeded shop in a fresh namespace named after the mixin's ``shop_namespace``; a fresh engine per test
    (engines bind to their loop)."""

    shop_namespace: ClassVar[str]

    @pytest.fixture(scope="class")
    def _duckdb_env_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        return _shop_storage(family, fresh_namespace(self.shop_namespace), tmp_path_factory.mktemp(self.shop_namespace))

    @pytest.fixture
    def duckdb_env(self, _duckdb_env_storage: YAMLStorage) -> SlayerQueryEngine:
        return SlayerQueryEngine(storage=_duckdb_env_storage)


class QueryChecks(_ShopEnv):
    shop_namespace = "shop"

    async def test_count_all(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "count(orders.*)"}]})
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 1
        assert result.data[0]["orders._count"] == 6

    async def test_regex_literal_extension_column(self, duckdb_env: SlayerQueryEngine) -> None:
        """A dataset field holding a ``(?:...)`` regex literal and a ``%``
        LIKE pattern executes verbatim; text() misread ``:too`` as a bind parameter."""
        orders = await duckdb_env.storage.get_dataset("orders")
        assert orders is not None
        await duckdb_env.storage.save_dataset(orders.model_copy(update={"name": "orders_rx", "fields": [
            *orders.fields, DatasetField(name="rx", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="CASE WHEN status LIKE '%pend%' OR status = '(?i)(?:too complicated|too complex)' THEN 1 ELSE 0 END")]), datatype=DataType.FLOAT),
        ]}))
        query = SlayerQuery(
            population="orders_rx",
            dimensions=[QueryDimension(field="orders_rx.rx")],
            metrics=[QueryMetric(metric="count(orders_rx.*)")],
        )
        result = await duckdb_env.execute(query=query)
        by_rx = {int(r["orders_rx.rx"]): r["orders_rx._count"] for r in result.data}
        assert by_rx == {1: 2, 0: 4}

    async def test_sum_measure(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.total)"}]})
        result = await duckdb_env.execute(query=query)
        assert float(result.data[0]["orders.total_sum"]) == 875.0

    async def test_avg_measure(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "avg(orders.avg_amount)"}]})
        result = await duckdb_env.execute(query=query)
        avg = float(result.data[0]["orders.avg_amount_avg"])
        assert abs(avg - 145.83) < 0.1

    async def test_group_by_status(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["orders.status"],
        })
        result = await duckdb_env.execute(query=query)
        by_status = {r["orders.status"]: r["orders._count"] for r in result.data}
        assert by_status["completed"] == 3
        assert by_status["pending"] == 2
        assert by_status["cancelled"] == 1

    async def test_filter_equals(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.status == 'completed'"],
        })
        result = await duckdb_env.execute(query=query)
        assert result.data[0]["orders._count"] == 3

    async def test_filter_gt(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.amount > 100"],
        })
        result = await duckdb_env.execute(query=query)
        assert result.data[0]["orders._count"] == 3  # 200, 150, 300

    async def test_order_by_desc(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["orders.status"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        })
        result = await duckdb_env.execute(query=query)
        assert result.data[0]["orders.status"] == "completed"

    async def test_limit(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["orders.status"],
            "limit": 2,
        })
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 2

    async def test_multiple_measures(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.total)"}],
            "dimensions": ["orders.status"],
        })
        result = await duckdb_env.execute(query=query)
        completed = next(r for r in result.data if r["orders.status"] == "completed")
        assert completed["orders._count"] == 3
        assert float(completed["orders.total_sum"]) == 450.0

    async def test_time_dimension_month_granularity(self, duckdb_env: SlayerQueryEngine) -> None:
        """DuckDB supports DATE_TRUNC natively."""
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
        })
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 3  # Jan, Feb, Mar

    async def test_time_dimension_with_date_range(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_at",
                "granularity": "month",
                "date_range": ["2024-01-01", "2024-02-28"],
            }],
        })
        result = await duckdb_env.execute(query=query)
        # Only Jan and Feb orders (4 orders)
        total = sum(r["orders._count"] for r in result.data)
        assert total == 4

    async def test_composite_filter(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.status == 'completed' or orders.status == 'pending'"],
        })
        result = await duckdb_env.execute(query=query)
        assert result.data[0]["orders._count"] == 5  # 3 completed + 2 pending

    async def test_time_shift_with_date_range(self, duckdb_env: SlayerQueryEngine) -> None:
        """time_shift with date_range should fetch shifted data from outside the filtered range."""
        # Query only March, ask for previous month (February)
        # Seed: Jan(300), Feb(200), Mar(375)
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
                date_range=["2024-03-01", "2024-03-31"],
            )],
            metrics=[
                QueryMetric(metric="sum(orders.total)"),
                QueryMetric(metric="time_shift(sum(orders.total), -1, 'month')", alias="prev_month"),
            ],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(375.0)
        # Previous month (Feb) fetched from DB, not NULL
        assert float(result.data[0]["prev_month"]) == pytest.approx(200.0)

    async def test_change_with_date_range(self, duckdb_env: SlayerQueryEngine) -> None:
        """change() with date_range should fetch previous period from outside the filtered range."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
                date_range=["2024-03-01", "2024-03-31"],
            )],
            metrics=[
                QueryMetric(metric="sum(orders.total)"),
                QueryMetric(metric="change(sum(orders.total))", alias="amount_change"),
            ],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 1
        # Mar(375) - Feb(200) = 175
        assert float(result.data[0]["amount_change"]) == pytest.approx(175.0)

    async def test_change_pct_with_date_range(self, duckdb_env: SlayerQueryEngine) -> None:
        """change_pct() with date_range should compute correct percentage from shifted data."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
                date_range=["2024-03-01", "2024-03-31"],
            )],
            metrics=[
                QueryMetric(metric="sum(orders.total)"),
                QueryMetric(metric="change_pct(sum(orders.total))", alias="pct"),
            ],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 1
        # (375 - 200) / 200 = 0.875
        assert float(result.data[0]["pct"]) == pytest.approx(0.875)

    async def test_multiple_date_range_shifts(self, duckdb_env: SlayerQueryEngine) -> None:
        """Multiple self-join transforms with different offsets should each get correct data."""
        # Query Feb only, ask for both previous (Jan) and next (Mar)
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
                date_range=["2024-02-01", "2024-02-29"],
            )],
            metrics=[
                QueryMetric(metric="sum(orders.total)"),
                QueryMetric(metric="time_shift(sum(orders.total), -1, 'month')", alias="prev"),
                QueryMetric(metric="time_shift(sum(orders.total), 1, 'month')", alias="next"),
            ],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(200.0)
        assert float(result.data[0]["prev"]) == pytest.approx(300.0)  # Jan
        assert float(result.data[0]["next"]) == pytest.approx(375.0)  # Mar

    async def test_unbounded_cumsum_matches_running_total(
        self, duckdb_env: SlayerQueryEngine
    ) -> None:
        """The unbounded ``cumsum`` a cumulative dbt metric maps to
        must numerically equal the running total of the per-grain metric.

        Monthly totals: Jan=300, Feb=200, Mar=375 → running totals 300, 500, 875.
        """
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
            )],
            metrics=[
                QueryMetric(metric="sum(orders.total)"),
                QueryMetric(metric="cumsum(sum(orders.total))", alias="running"),
            ],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        result = await duckdb_env.execute(query=query)
        assert result.row_count == 3
        # Base per-grain totals (guards the underlying aggregation path)...
        totals = [float(r["orders.total_sum"]) for r in result.data]
        assert totals == pytest.approx([300.0, 200.0, 375.0])
        # ...and the cumulative running total derived from them.
        running = [float(r["running"]) for r in result.data]
        assert running == pytest.approx([300.0, 500.0, 875.0])


# --------------------------------------------------------------------------- #
# Ingestion (FK rollup, comments)
# --------------------------------------------------------------------------- #
async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    client = SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=client, **kwargs)
    finally:
        await client.aclose()
        client.close()


async def _rollup_engine(env: tuple[list[SlayerDataset], DatasourceConfig], base: Path) -> SlayerQueryEngine:
    """An engine over the ingested datasets, stored under ``base``."""
    models, ds = env
    storage = YAMLStorage(base_dir=str(base))
    await storage.save_datasource(ds)
    for m in models:
        await storage.save_dataset(m)
    return SlayerQueryEngine(storage=storage)


class _IngestEnv:
    """Tables with FK relationships in a fresh namespace named after the mixin's ``ingest_namespace``, ingested via
    rollup.

    Class-scoped: tests destructure ``(models, ds)`` and build their own ephemeral storage, never mutating it.
    """

    ingest_namespace: ClassVar[str]

    @pytest.fixture(scope="class")
    def duckdb_ingest_env(self, family: FamilyProvider) -> tuple[list[SlayerDataset], DatasourceConfig]:
        namespace = fresh_namespace(self.ingest_namespace)
        family.run(namespace, [
            """
        CREATE TABLE regions (
            id INTEGER PRIMARY KEY,
            name VARCHAR NOT NULL
        )
            """,
            """
        CREATE TABLE customers (
            id INTEGER PRIMARY KEY,
            name VARCHAR NOT NULL,
            region_id INTEGER REFERENCES regions(id)
        )
            """,
            """
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            amount DECIMAL(10,2) NOT NULL,
            customer_id INTEGER REFERENCES customers(id)
        )
            """,
            "COMMENT ON TABLE orders IS 'All orders'",
            "COMMENT ON COLUMN orders.amount IS 'Order amount'",
            insert("regions", [(1, "US"), (2, "EU")]),
            insert("customers", [(1, "Acme", 1), (2, "Globex", 2), (3, "Initech", 1)]),
            insert("orders", [(1, 100, 1), (2, 200, 1), (3, 50, 2), (4, 150, 3)]),
        ])
        ds = family.datasource(namespace, name="testduckdb")
        models = run_sync(_ingest(ds))
        return models, ds


class IngestionChecks(_IngestEnv):
    ingest_namespace = "ingest"

    def test_orders_has_own_columns_only(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig]) -> None:
        """After ingestion, datasets only have their own fields (no flattened joined dims)."""
        models, _ = duckdb_ingest_env
        orders = next(m for m in models if m.name == "orders")

        col_names = [c.name for c in orders.fields]
        # Should have own fields only.
        assert "id" in col_names
        assert "customer_id" in col_names
        # In v2, every non-joined field appears once (numeric fields included).
        assert "amount" in col_names
        # Joined dimensions are resolved via relationship graph, not pre-flattened.
        assert not any("." in name for name in col_names)

    def test_orders_uses_sql_table_with_joins(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig]) -> None:
        models, _ = duckdb_ingest_env
        orders = next(m for m in models if m.name == "orders")

        # Datasets with relationships use sql_table + explicit relationships (no baked sql)
        assert orders.source_table() is not None
        assert orders.source_query() is None
        assert len(orders.relationships) > 0
        join_targets = [j.to for j in orders.relationships]
        assert "customers" in join_targets
        # Multi-hop targets (regions) are NOT baked in — resolved at query time
        assert "regions" not in join_targets

    def test_regions_has_no_rollup(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig]) -> None:
        models, _ = duckdb_ingest_env
        regions = next(m for m in models if m.name == "regions")

        # Regions references nothing, should keep sql_table
        assert regions.source_table() is not None
        assert regions.source_query() is None

    def test_orders_has_no_named_measures_after_ingest(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig]) -> None:
        """After ingestion, dataset.metrics (expression list) is empty in v2.

        v1 generated row-level measures from each non-ID field. In v2, those
        live on ``fields`` instead and ``metrics`` (named expressions) is an
        opt-in library users populate themselves.
        """
        models, _ = duckdb_ingest_env
        orders = next(m for m in models if m.name == "orders")
        assert orders.metrics == []
        # The 'amount' field lives on .fields now.
        col_names = [c.name for c in orders.fields]
        assert "amount" in col_names

    async def test_rollup_query_group_by_customer(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig],
                                                  tmp_path: Path) -> None:
        """Query orders grouped by rolled-up customer name."""
        engine = await _rollup_engine(duckdb_ingest_env, tmp_path)

        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["customers.name"],
        })
        result = await engine.execute(query=query)

        by_name = {r["customers.name"]: r["orders._count"] for r in result.data}
        assert by_name["Acme"] == 2
        assert by_name["Globex"] == 1
        assert by_name["Initech"] == 1

    async def test_rollup_query_group_by_region(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig],
                                                tmp_path: Path) -> None:
        """Query orders grouped by transitively rolled-up region name."""
        engine = await _rollup_engine(duckdb_ingest_env, tmp_path)

        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.amount)"}],
            "dimensions": ["customers.regions.name"],
        })
        result = await engine.execute(query=query)

        by_region = {r["customers.regions.name"]: r for r in result.data}
        assert by_region["US"]["orders._count"] == 3  # Acme(2) + Initech(1)
        assert by_region["EU"]["orders._count"] == 1  # Globex(1)
        assert float(by_region["US"]["orders.amount_sum"]) == 450.0  # 100+200+150
        assert float(by_region["EU"]["orders.amount_sum"]) == 50.0


class IngestCommentChecks(_IngestEnv):
    ingest_namespace = "ingestcomments"

    def test_table_and_column_comments_imported(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig]) -> None:
        models, _ = duckdb_ingest_env
        orders = next(m for m in models if m.name == "orders")
        assert orders.description == "All orders"
        by_name = {c.name: c for c in orders.fields}
        assert by_name["amount"].description == "Order amount"
        assert by_name["id"].description is None

    def test_uncommented_table_has_no_description(self, duckdb_ingest_env: tuple[list[SlayerDataset], DatasourceConfig]) -> None:
        models, _ = duckdb_ingest_env
        regions = next(m for m in models if m.name == "regions")
        assert regions.description is None


# --------------------------------------------------------------------------- #
# Median / percentile and statistical aggregations on the shop
# --------------------------------------------------------------------------- #
class MedianPercentileChecks(_ShopEnv):
    """Lock in DuckDB median/percentile so the static-expression refactor
    (moving percentile out of BUILTIN_AGGREGATION_FORMULAS into the
    dialect-aware _build_percentile method) doesn't silently regress.

    DuckDB receives `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x)` from
    the generator, which sqlglot transpiles to `QUANTILE_CONT(x, p ORDER BY x)`.
    """

    shop_namespace = "median"

    async def test_median(self, duckdb_env: SlayerQueryEngine) -> None:
        # amounts = [100, 200, 50, 150, 75, 300] -> median 125
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "median(orders.total)"}]})
        result = await duckdb_env.execute(query=query)
        assert float(result.data[0]["orders.total_median"]) == pytest.approx(125.0)

    async def test_percentile_quartiles(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [
                {"metric": "percentile(orders.total, p=0.25)"},
                {"metric": "percentile(orders.total, p=0.75)"},
            ],
        })
        result = await duckdb_env.execute(query=query)
        row = result.data[0]
        assert float(row["orders.total_percentile_p_0_25"]) == pytest.approx(81.25)
        assert float(row["orders.total_percentile_p_0_75"]) == pytest.approx(187.5)

    async def test_median_grouped(self, duckdb_env: SlayerQueryEngine) -> None:
        # completed: [100, 150, 200] -> 150
        # pending:   [50, 300]       -> 175
        # cancelled: [75]            -> 75
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "median(orders.total)"}],
            "dimensions": ["orders.status"],
        })
        result = await duckdb_env.execute(query=query)
        by_status = {
            r["orders.status"]: float(r["orders.total_median"]) for r in result.data
        }
        assert by_status["completed"] == pytest.approx(150)
        assert by_status["pending"] == pytest.approx(175)
        assert by_status["cancelled"] == pytest.approx(75)


class StatAggregationChecks(_ShopEnv):
    """Cross-dialect smoke on DuckDB. DuckDB has native
    STDDEV_SAMP / STDDEV_POP / VAR_SAMP / VAR_POP / CORR (via sqlglot
    transpilation, may emit VARIANCE for var_samp). Same expected
    numeric results as Postgres / SQLite.
    """

    shop_namespace = "stats"

    async def test_stddev_samp_native_duckdb(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "stddev_samp(orders.total)"}]})
        result = await duckdb_env.execute(query=query)
        amounts = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        assert float(result.data[0]["orders.total_stddev_samp"]) == pytest.approx(
            statistics.stdev(amounts), rel=1e-9
        )

    async def test_var_pop_native_duckdb(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "var_pop(orders.total)"}]})
        result = await duckdb_env.execute(query=query)
        amounts = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        assert float(result.data[0]["orders.total_var_pop"]) == pytest.approx(
            statistics.pvariance(amounts), rel=1e-9
        )

    async def test_corr_native_duckdb(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "corr(orders.total, other=orders.customer_id)"}],
        })
        result = await duckdb_env.execute(query=query)
        xs = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        ys = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
        expected = statistics.correlation(xs, ys)
        assert float(result.data[0]["orders.total_corr_other_customer_id"]) == pytest.approx(
            expected, rel=1e-9
        )

    async def test_covar_samp_native_duckdb(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "covar_samp(orders.total, other=orders.customer_id)"}],
        })
        result = await duckdb_env.execute(query=query)
        xs = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        ys = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
        n = len(xs)
        mx, my = sum(xs) / n, sum(ys) / n
        expected = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (n - 1)
        assert float(
            result.data[0]["orders.total_covar_samp_other_customer_id"]
        ) == pytest.approx(expected, rel=1e-9)

    async def test_covar_pop_native_duckdb(self, duckdb_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "covar_pop(orders.total, other=orders.customer_id)"}],
        })
        result = await duckdb_env.execute(query=query)
        xs = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        ys = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
        n = len(xs)
        mx, my = sum(xs) / n, sum(ys) / n
        expected = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / n
        assert float(
            result.data[0]["orders.total_covar_pop_other_customer_id"]
        ) == pytest.approx(expected, rel=1e-9)

    async def test_log10_round_trip_duckdb(self, duckdb_env: SlayerQueryEngine) -> None:
        """A `log10(amount)` expression must execute correctly on
        DuckDB (native single-arg LOG10) and the emitted SQL must contain
        `log10(...)` rather than the canonicalised `LOG(10, ...)`."""
        existing = await duckdb_env.storage.get_dataset("orders")
        assert existing is not None
        cols = list(existing.fields) + [
            DatasetField(name="log_amount", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="log10(amount)")]), datatype=DataType.FLOAT),
        ]
        await duckdb_env.save_dataset(
            SlayerDataset(
                name=existing.name,
                source=existing.source_table(),
                data_source=existing.data_source,
                fields=cols,
            )
        )

        result = await duckdb_env.execute(
            SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "max(orders.log_amount)"}]})
        )
        # max(amount) = 300, log10(300) ≈ 2.4771
        assert float(result.data[0]["orders.log_amount_max"]) == pytest.approx(
            math.log10(300.0), rel=1e-9
        )

        dry = await duckdb_env.execute(
            SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "max(orders.log_amount)"}]}),
            dry_run=True,
        )
        assert dry.sql is not None
        sql = dry.sql.lower()
        assert "log10(" in sql, (
            f"Expected literal log10(...) in emitted SQL, got:\n{dry.sql}"
        )
        assert "log(10," not in sql.replace(" ", ""), (
            f"Emitted SQL must not canonicalise log10 to LOG(10, ...):\n{dry.sql}"
        )


# --------------------------------------------------------------------------- #
# Window functions in filters
# --------------------------------------------------------------------------- #
class WindowedFilterChecks:
    @pytest.fixture
    def planets_duckdb_env(self, family: FamilyProvider, tmp_path: Path) -> SlayerQueryEngine:
        """Planets: a DatasetField.sql with `row_number() over (...)`."""
        namespace = fresh_namespace("planets")
        family.run(namespace, [
            """
            CREATE TABLE planets (
                id INTEGER PRIMARY KEY,
                name VARCHAR NOT NULL,
                mass DECIMAL(10, 4) NOT NULL
            )
            """,
            insert("planets", [
                (1, "Mercury", 0.33),
                (2, "Venus", 4.87),
                (3, "Earth", 5.97),
                (4, "Mars", 0.642),
                (5, "Jupiter", 1898.0),
                (6, "Saturn", 568.0),
                (7, "Uranus", 86.8),
                (8, "Neptune", 102.0),
            ]),
        ])
        storage = family_storage(family, namespace, tmp_path / "storage", name="planets_duckdb", datasets=[
            SlayerDataset(
                name="planets",
                source="planets",
                data_source="planets_duckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                    DatasetField(name="name", expression="name", datatype=DataType.STRING),
                    DatasetField(name="mass", expression="mass", datatype=DataType.FLOAT),
                    DatasetField(
                        name="rn",
                        expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="row_number() over (order by mass desc)")]),
                        datatype=DataType.FLOAT,
                    ),
                ], primary_key=['id'],
            ),
        ])
        return SlayerQueryEngine(storage=storage)

    async def test_filter_on_windowed_column_duckdb(self, planets_duckdb_env: SlayerQueryEngine) -> None:
        """A filter on a windowed field applies outside the materialised window."""
        engine = planets_duckdb_env
        query = SlayerQuery.model_validate({
            "population": "planets",
            "dimensions": ["planets.name"],
            "filters": ["planets.rn <= 3"],
        })
        result = await engine.execute(query)
        assert {r["planets.name"] for r in result.data} == {"Jupiter", "Saturn", "Neptune"}


# --------------------------------------------------------------------------- #
# Cross-dataset derived ``DatasetField.sql`` chaining
# --------------------------------------------------------------------------- #
class DerivedChainChecks:
    @pytest.fixture
    def duckdb_derived_chain_env(self, family: FamilyProvider, tmp_path: Path) -> SlayerQueryEngine:
        namespace = fresh_namespace("derivedchain")
        family.run(namespace, [
            "CREATE TABLE b_tbl (id INTEGER PRIMARY KEY, foo_raw DOUBLE)",
            "CREATE TABLE a_tbl (id INTEGER PRIMARY KEY, bar DOUBLE, b_id INTEGER, raw_a DOUBLE)",
            "INSERT INTO b_tbl VALUES (1, 200.0), (2, 50.0)",
            "INSERT INTO a_tbl VALUES (10, 4.0, 1, 100.0), (11, 1.0, 2, 5.0)",
        ])
        storage = family_storage(family, namespace, tmp_path / "storage", name="ds", datasets=[
            SlayerDataset(
                name="b_tbl",
                data_source="ds",
                source="b_tbl",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                    DatasetField(name="foo_raw", expression="foo_raw", datatype=DataType.FLOAT),
                    DatasetField(name="foo_normalized", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="foo_raw / 100.0")]), datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="a_tbl",
                data_source="ds",
                source="a_tbl",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                    DatasetField(name="bar", expression="bar", datatype=DataType.FLOAT),
                    DatasetField(name="b_id", expression="b_id", datatype=DataType.FLOAT),
                    DatasetField(
                        name="ratio_using_derived",
                        expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="a_tbl.bar / b_tbl.foo_normalized")]),
                        datatype=DataType.FLOAT,
                    ),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="b_tbl", from_columns=["b_id"], to_columns=["id"])],
            ),
        ])
        return SlayerQueryEngine(storage=storage)

    async def test_integration_duckdb_cross_model_derived_columnsql(
        self, duckdb_derived_chain_env: SlayerQueryEngine,
    ) -> None:
        response = await duckdb_derived_chain_env.execute(
            SlayerQuery(
                population="a_tbl",
                dimensions=[
                    QueryDimension(field="a_tbl.id"),
                    QueryDimension(field="a_tbl.ratio_using_derived"),
                ],
                order=[OrderItem(field="a_tbl.id", direction="asc")],
            )
        )
        assert response.row_count == 2
        assert float(response.data[0]["a_tbl.ratio_using_derived"]) == pytest.approx(2.0)
        assert float(response.data[1]["a_tbl.ratio_using_derived"]) == pytest.approx(2.0)


# --------------------------------------------------------------------------- #
# Executed-value coverage for first/last over a relationship-crossing derived
# source. The aggregate isolates into a host-rooted CTE where the crossed value
# is materialised inside the ranked subquery.
# --------------------------------------------------------------------------- #
class CrossJoinFirstLastChecks:
    @pytest.fixture(scope="class")
    def _first_last_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        """orders → customers → regions chain with a relationship-crossing derived field on
        orders (``customers__regions.payment_amount``) plus a single-hop derived
        field (``customers.balance``)."""
        namespace = fresh_namespace("firstlast")
        family.run(namespace, [
            "CREATE TABLE regions (id INTEGER PRIMARY KEY, payment_amount DECIMAL(10,2) NOT NULL)",
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, region_id INTEGER, balance DECIMAL(10,2) NOT NULL)",
            """
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            customer_id INTEGER,
            amount DECIMAL(10,2) NOT NULL,
            created_at TIMESTAMP NOT NULL
        )
            """,
            insert("regions", [(1, 10.0), (2, 20.0)]),
            insert("customers", [(1, 1, 100.0), (2, 2, 200.0)]),
            insert("orders", [
                (1, 1, 100, "2024-01-01 10:00:00"),   # region 1 (pay 10), earliest
                (2, 2, 200, "2024-03-01 10:00:00"),   # region 2 (pay 20), latest
                (3, 1, 50, "2024-02-01 10:00:00"),    # region 1 (pay 10), middle
            ]),
        ])
        return family_storage(family, namespace, tmp_path_factory.mktemp(namespace) / "storage", name="testduckdb", datasets=[
            SlayerDataset(
                name="regions", source="regions", data_source="testduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="payment_amount", expression="payment_amount", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="customers", source="customers", data_source="testduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="region_id", expression="region_id", datatype=DataType.INTEGER),
                    DatasetField(name="balance", expression="balance", datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
            ),
            SlayerDataset(
                name="orders", source="orders", data_source="testduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                    DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                    DatasetField(name="region_payment", expression="customers.regions.payment_amount", datatype=DataType.FLOAT),
                    DatasetField(name="cust_balance", expression="customers.balance", datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
            ),
        ])

    @pytest.fixture
    def first_last_env(self, _first_last_storage: YAMLStorage) -> SlayerQueryEngine:
        return SlayerQueryEngine(storage=_first_last_storage)

    async def test_last_path_aliased_source_value(self, first_last_env: SlayerQueryEngine) -> None:
        # Latest order (2024-03-01) → customer 2 → region 2 → payment 20.0.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="last(orders.region_payment, orders.created_at)")],
        )
        result = await first_last_env.execute(query=query)
        assert float(result.data[0]["orders.region_payment_last_created_at"]) == pytest.approx(20.0)

    async def test_first_path_aliased_source_value(self, first_last_env: SlayerQueryEngine) -> None:
        # Earliest order (2024-01-01) → customer 1 → region 1 → payment 10.0.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="first(orders.region_payment, orders.created_at)")],
        )
        result = await first_last_env.execute(query=query)
        assert float(result.data[0]["orders.region_payment_first_created_at"]) == pytest.approx(10.0)

    async def test_single_dot_source_value(self, first_last_env: SlayerQueryEngine) -> None:
        # Latest order → customer 2 → balance 200.0.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="last(orders.cust_balance, orders.created_at)")],
        )
        result = await first_last_env.execute(query=query)
        assert float(result.data[0]["orders.cust_balance_last_created_at"]) == pytest.approx(200.0)

    async def test_cross_join_last_coexists_with_regular_sum(self, first_last_env: SlayerQueryEngine) -> None:
        # region_payment:last → 20.0; amount:sum → 350.0 (100+200+50).
        query = SlayerQuery(
            population="orders",
            metrics=[
                QueryMetric(metric="last(orders.region_payment, orders.created_at)"),
                QueryMetric(metric="sum(orders.amount)"),
            ],
        )
        result = await first_last_env.execute(query=query)
        row = result.data[0]
        assert float(row["orders.region_payment_last_created_at"]) == pytest.approx(20.0)
        assert float(row["orders.amount_sum"]) == pytest.approx(350.0)

    async def test_having_on_cross_join_last(self, first_last_env: SlayerQueryEngine) -> None:
        # HAVING region_payment:last > 15 → 20.0 passes → one row.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="last(orders.region_payment, orders.created_at)")],
            filters=["last(orders.region_payment, orders.created_at) > 15"],
        )
        result = await first_last_env.execute(query=query)
        assert result.row_count == 1
        assert float(result.data[0]["orders.region_payment_last_created_at"]) == pytest.approx(20.0)

    async def test_having_on_cross_join_last_excludes(self, first_last_env: SlayerQueryEngine) -> None:
        # HAVING region_payment:last > 25 → 20.0 fails → zero rows.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="last(orders.region_payment, orders.created_at)")],
            filters=["last(orders.region_payment, orders.created_at) > 25"],
        )
        result = await first_last_env.execute(query=query)
        assert result.row_count == 0


# --------------------------------------------------------------------------- #
# SIBLING PROTECTION: a host field defined across the unproven 1:N hop is
# refused when aggregated; the crossing sum is spelled on line_items and
# isolates into its own producer, so it never multiplies sibling metrics.
# --------------------------------------------------------------------------- #
class SiblingProtectionChecks:
    @pytest.fixture(scope="class")
    def _sibling_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        """orders → line_items (1:N). ``li_qty`` on orders crosses that relationship
        (sql=``line_items.qty``); order 1 has TWO line items so any base-pull
        would double-count order 1's local values."""
        namespace = fresh_namespace("sibling")
        family.run(namespace, [
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT, "
            "amount DECIMAL(10,2) NOT NULL, created_at TIMESTAMP NOT NULL)",
            "CREATE TABLE line_items (id INTEGER PRIMARY KEY, "
            "order_id INTEGER, qty DECIMAL(10,2) NOT NULL)",
            insert("orders", [
                (1, "paid", 10.0, "2024-01-01 10:00:00"),
                (2, "unpaid", 30.0, "2024-02-01 10:00:00"),
            ]),
            insert("line_items", [
                (1, 1, 2.0),   # order 1, qty 2
                (2, 1, 3.0),   # order 1, qty 3  (1:N — two items on order 1)
                (3, 2, 5.0),   # order 2, qty 5
            ]),
        ])
        return family_storage(family, namespace, tmp_path_factory.mktemp(namespace) / "storage", name="siblingduckdb", datasets=[
            SlayerDataset(
                name="line_items", source="line_items", data_source="siblingduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="order_id", expression="order_id", datatype=DataType.INTEGER),
                    DatasetField(name="qty", expression="qty", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="orders", source="orders", data_source="siblingduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="status", expression="status", datatype=DataType.STRING),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                    DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                    DatasetField(name="li_qty", expression="line_items.qty", datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="line_items", from_columns=["id"], to_columns=["order_id"])],
            ),
        ])

    @pytest.fixture
    def sibling_env(self, _sibling_storage: YAMLStorage) -> SlayerQueryEngine:
        return SlayerQueryEngine(storage=_sibling_storage)

    async def test_local_sibling_not_multiplied_by_crossing_measure(
        self, sibling_env: SlayerQueryEngine,
    ) -> None:
        # amount:sum must be 40.0 (10 + 30) — NOT 50.0, which a base-pulled
        # line_items join would produce (order 1 counted once per line item).
        # The crossing sum is spelled on its own dataset: 2+3+5 = 10.
        query = SlayerQuery(
            population="orders",
            metrics=[
                QueryMetric(metric="sum(orders.amount)"),
                QueryMetric(metric="sum(line_items.qty)", alias="li_qty_sum"),
            ],
        )
        result = await sibling_env.execute(query=query)
        row = result.data[0]
        assert float(row["orders.amount_sum"]) == pytest.approx(40.0)
        assert float(row["li_qty_sum"]) == pytest.approx(10.0)

    async def test_derived_column_across_unproven_hop_refused(
        self, sibling_env: SlayerQueryEngine,
    ) -> None:
        # A host field defined across the unproven 1:N hop (li_qty =
        # line_items.qty) is not a function of an order row: aggregating it as
        # host-local fails closed and names the cross-dataset spelling.
        query = SlayerQuery(
            population="orders",
            metrics=[
                QueryMetric(metric="sum(orders.amount)"),
                QueryMetric(metric="sum(orders.li_qty)"),
            ],
        )
        with pytest.raises(ValueError) as ei:
            await sibling_env.execute(query=query)
        message = str(ei.value)
        assert "line_items" in message
        assert "Aggregate the target field directly" in message

    async def test_local_first_last_sibling_protected(
        self, sibling_env: SlayerQueryEngine,
    ) -> None:
        # The ranked host scope must not be fanned out by the crossing
        # sibling's producer: last-by-created_at is order 2 → amount 30.0.
        query = SlayerQuery(
            population="orders",
            metrics=[
                QueryMetric(metric="last(orders.amount, orders.created_at)"),
                QueryMetric(metric="sum(line_items.qty)", alias="li_qty_sum"),
            ],
        )
        result = await sibling_env.execute(query=query)
        row = result.data[0]
        assert float(row["orders.amount_last_created_at"]) == pytest.approx(30.0)
        assert float(row["li_qty_sum"]) == pytest.approx(10.0)

    async def test_crossing_kwarg_multiply_per_match_value(
        self, sibling_env: SlayerQueryEngine,
    ) -> None:
        # A kwarg crossing the unproven 1:N would fan the host operand
        # silently — a hard error naming the hop and the remedy.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="weighted_avg(orders.amount, weight=orders.li_qty)")],
        )
        with pytest.raises(ValueError) as ei:
            await sibling_env.execute(query=query)
        message = str(ei.value)
        assert "line_items" in message
        assert any(w in message.lower() for w in ("cardinality", "unique", "declare"))

    async def test_host_row_filter_inherited_into_isolated_scope(
        self, sibling_env: SlayerQueryEngine,
    ) -> None:
        # F4: the host ROW filter reaches the line_items producer over the
        # proven back-hop — only order 1 ('paid') contributes: 2+3 = 5.0.
        query = SlayerQuery(
            population="orders",
            metrics=[
                QueryMetric(metric="sum(orders.amount)"),
                QueryMetric(metric="sum(line_items.qty)", alias="li_qty_sum"),
            ],
            filters=["orders.status = 'paid'"],
        )
        result = await sibling_env.execute(query=query)
        row = result.data[0]
        assert float(row["orders.amount_sum"]) == pytest.approx(10.0)
        assert float(row["li_qty_sum"]) == pytest.approx(5.0)


# --------------------------------------------------------------------------- #
# F1 / F4 semantic pins — executed-value coverage.
#   F4: a host-local filter restricts a scalar cross-dataset aggregate's
#       population by semi-join — the aggregate counts exactly the target rows
#       related to at least one passing host row.
#   F1: a 1:N crossing aggregate keeps multiply-per-match semantics.
# --------------------------------------------------------------------------- #
class SemanticValueChecks:
    @pytest.fixture(scope="class")
    def _f1f4_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        """orders → customers chain. customer 3 has NO orders; customer 2 is
        reached only via an UNPAID order — so a host `status='paid'` filter that
        (wrongly) leaked into the target scalar would change the customer sum."""
        namespace = fresh_namespace("f1f4")
        family.run(namespace, [
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, balance DECIMAL(10,2) NOT NULL)",
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, status TEXT, amount DECIMAL(10,2))",
            insert("customers", [(1, 100.0), (2, 200.0), (3, 400.0)]),
            insert("orders", [
                (1, 1, "paid", 10.0),     # customer 1, paid
                (2, 1, "paid", 20.0),     # customer 1, paid (1:N — two paid orders)
                (3, 2, "unpaid", 30.0),   # customer 2, reached only via unpaid
                # customer 3 (balance 400) has NO orders at all.
            ]),
        ])
        return family_storage(family, namespace, tmp_path_factory.mktemp(namespace) / "storage", name="f1f4duckdb", datasets=[
            SlayerDataset(
                name="customers", source="customers", data_source="f1f4duckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="balance", expression="balance", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="orders", source="orders", data_source="f1f4duckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
                    DatasetField(name="status", expression="status", datatype=DataType.STRING),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
            ),
        ])

    @pytest.fixture
    def f1f4_env(self, _f1f4_storage: YAMLStorage) -> SlayerQueryEngine:
        return SlayerQueryEngine(storage=_f1f4_storage)

    async def test_f4_scalar_cross_model_agg_semi_joins_host_paid_filter(self, f1f4_env) -> None:
        # Scalar customers.balance:sum counts customers with at least
        # one paid order — only customer 1 (100.0); customer 3 has no orders
        # and customer 2 is reached only via an unpaid order.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            filters=["orders.status = 'paid'"],
        )
        result = await f1f4_env.execute(query=query)
        assert float(result.data[0]["customers.balance_sum"]) == pytest.approx(100.0)

    async def test_f4_scalar_cross_model_agg_semi_joins_host_unpaid_filter(self, f1f4_env) -> None:
        # Second host filter (status='unpaid') — only customer 2 (200.0).
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            filters=["orders.status = 'unpaid'"],
        )
        result = await f1f4_env.execute(query=query)
        assert float(result.data[0]["customers.balance_sum"]) == pytest.approx(200.0)

    async def test_f4_scalar_cross_model_agg_no_matching_host_rows(self, f1f4_env) -> None:
        # A host filter matching no orders still returns the unit row, the target
        # scalar reading its empty value (NULL).
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            filters=["orders.status = 'nonexistent'"],
        )
        result = await f1f4_env.execute(query=query)
        assert result.row_count == 1, result.data
        assert result.data == [{"customers.balance_sum": None}]

    async def test_cross_model_scalar_broadcasts_to_every_host_group(self, f1f4_env) -> None:
        # A cross-dataset aggregate that shares no grain with the host dimension
        # (customers.balance:sum by orders.status) is, under explicit broadcast,
        # a scalar broadcast to every host group — each status shows the full 700.
        query = SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(customers.balance)")],
            dimensions=[QueryDimension(field="orders.status")],
            to_many_handling="broadcast",
        )
        result = await f1f4_env.execute(query=query)
        by_status = {
            row["orders.status"]: float(row["customers.balance_sum"])
            for row in result.data
        }
        assert by_status["paid"] == pytest.approx(700.0), by_status
        assert by_status["unpaid"] == pytest.approx(700.0), by_status


# --------------------------------------------------------------------------- #
# A cross-dataset aggregate grouped by a joined DERIVED dimension
# (shared-grain rendering), so the native ``IS NOT DISTINCT FROM`` grain
# join-back path runs end-to-end (SQLite uses the ``IS`` override).
# orders → customers → regions chain with a target-local derived dim
# (``ltv_x2``) and a crossing one (``deep_pop`` = regions.population,
# nullable for the NULL-grain group).
# --------------------------------------------------------------------------- #
class DerivedSharedGrainChecks:
    @pytest.fixture(scope="class")
    def _shared_grain_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        namespace = fresh_namespace("sharedgrain")
        family.run(namespace, [
            "CREATE TABLE regions (id INTEGER PRIMARY KEY, population DOUBLE)",
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, region_id INTEGER, "
            "lifetime_value DOUBLE, signup_at TIMESTAMP)",
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, "
            "amount DOUBLE, created_at TIMESTAMP)",
            # region 3 has NULL population — the nullable derived grain.
            insert("regions", [(1, 100.0), (2, 200.0), (3, None)]),
            insert("customers", [
                (1, 1, 10.0, "2024-01-01 00:00:00"),
                (2, 1, 30.0, "2024-03-01 00:00:00"),
                (3, 2, 20.0, "2024-02-01 00:00:00"),
                (4, 3, 40.0, "2024-04-01 00:00:00"),
            ]),
            insert("orders", [
                (1, 1, 5.0, "2024-01-05 00:00:00"),
                (2, 2, 7.0, "2024-03-05 00:00:00"),
                (3, 3, 9.0, "2024-02-05 00:00:00"),
                (4, 4, 11.0, "2024-04-05 00:00:00"),
            ]),
        ])
        return family_storage(family, namespace, tmp_path_factory.mktemp(namespace) / "storage", name="testduckdb", datasets=[
            SlayerDataset(
                name="regions", source="regions", data_source="testduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="population", expression="population", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="customers", source="customers", data_source="testduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="region_id", expression="region_id", datatype=DataType.INTEGER),
                    DatasetField(name="lifetime_value", expression="lifetime_value", datatype=DataType.FLOAT),
                    DatasetField(name="signup_at", expression="signup_at", datatype=DataType.DATETIME),
                    DatasetField(name="ltv_x2", expression="lifetime_value * 2", datatype=DataType.FLOAT),
                    DatasetField(name="deep_pop", expression="regions.population", datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])],
                default_time_dimension="signup_at",
            ),
            SlayerDataset(
                name="orders", source="orders", data_source="testduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                    DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
                default_time_dimension="created_at",
            ),
        ])

    @pytest.fixture
    def shared_grain_env(self, _shared_grain_storage: YAMLStorage) -> SlayerQueryEngine:
        return SlayerQueryEngine(storage=_shared_grain_storage)

    async def test_target_local_derived_grain(self, shared_grain_env: SlayerQueryEngine) -> None:
        # Group cross-dataset sum by target-local ltv_x2.
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="customers.ltv_x2")],
            metrics=[QueryMetric(metric="sum(customers.lifetime_value)")],
        )
        result = await shared_grain_env.execute(query=query)
        by_grain = {
            r["customers.ltv_x2"]: float(r["customers.lifetime_value_sum"])
            for r in result.data
        }
        # ltv 10→grain 20 (sum 10), 30→60 (30), 20→40 (20), 40→80 (40).
        assert by_grain[20.0] == pytest.approx(10.0), result.data
        assert by_grain[60.0] == pytest.approx(30.0), result.data
        assert by_grain[40.0] == pytest.approx(20.0), result.data
        assert by_grain[80.0] == pytest.approx(40.0), result.data

    async def test_crossing_derived_grain(self, shared_grain_env: SlayerQueryEngine) -> None:
        # Group cross-dataset sum by crossing deep_pop = regions.population.
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="customers.deep_pop")],
            metrics=[QueryMetric(metric="sum(customers.lifetime_value)")],
        )
        result = await shared_grain_env.execute(query=query)
        by_pop = {
            r["customers.deep_pop"]: r["customers.lifetime_value_sum"]
            for r in result.data
        }
        # region 1 (pop 100): ltv 10 + 30 = 40; region 2 (pop 200): 20.
        assert float(by_pop[100.0]) == pytest.approx(40.0), result.data
        assert float(by_pop[200.0]) == pytest.approx(20.0), result.data

    async def test_crossing_derived_grain_null_group_retained(
        self, shared_grain_env: SlayerQueryEngine
    ) -> None:
        # The NULL-population group (region 3) retains its aggregate via the
        # native IS NOT DISTINCT FROM join-back.
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="customers.deep_pop")],
            metrics=[QueryMetric(metric="sum(customers.lifetime_value)")],
        )
        result = await shared_grain_env.execute(query=query)
        by_pop = {
            r["customers.deep_pop"]: r["customers.lifetime_value_sum"]
            for r in result.data
        }
        assert None in by_pop, result.data
        # customer 4 (region 3, NULL pop) has lifetime_value 40.
        assert float(by_pop[None]) == pytest.approx(40.0), result.data

    async def test_first_last_crossing_derived_grain(
        self, shared_grain_env: SlayerQueryEngine
    ) -> None:
        # last(lifetime_value ORDER BY signup_at) per crossing population group.
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="customers.deep_pop")],
            metrics=[QueryMetric(
                metric="last(customers.lifetime_value, customers.signup_at)")],
        )
        result = await shared_grain_env.execute(query=query)
        by_pop = {
            r["customers.deep_pop"]:
                r["customers.lifetime_value_last_signup_at"]
            for r in result.data
        }
        # region 1 (pop 100): customers 1 (Jan) & 2 (Mar) → latest = 30.
        assert float(by_pop[100.0]) == pytest.approx(30.0), result.data
        assert float(by_pop[200.0]) == pytest.approx(20.0), result.data


# --------------------------------------------------------------------------- #
# Greatest/least NULL witness (an engine whose native GREATEST skips NULLs).
# --------------------------------------------------------------------------- #
class GreatestLeastNullChecks:
    @pytest.fixture(scope="class")
    def _nullable_disc_storage(self, family: FamilyProvider, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
        """A nullable ``disc`` column; DuckDB's native ``GREATEST`` / ``LEAST`` skip NULLs."""
        namespace = fresh_namespace("nulldisc")
        family.run(namespace, [
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, amount DOUBLE, disc DOUBLE)",
            insert("orders", [(1, 10.0, None), (2, 20.0, 5.0), (3, 30.0, None), (4, None, None)]),
        ])
        return family_storage(family, namespace, tmp_path_factory.mktemp(namespace) / "storage", name="testduckdb", datasets=[
            SlayerDataset(
                name="orders", source="orders", data_source="testduckdb",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                    DatasetField(name="disc", expression="disc", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
        ])

    @pytest.fixture
    def nullable_disc_env(self, _nullable_disc_storage: YAMLStorage) -> SlayerQueryEngine:
        return SlayerQueryEngine(storage=_nullable_disc_storage)

    async def _values(self, engine, expression):
        result = await engine.execute(query=SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="orders.id")],
            metrics=[QueryMetric(metric=expression, alias="g")],
        ))
        return {int(r["orders.id"]): r["g"] for r in result.data}

    async def test_greatest_is_null_on_a_null_argument(self, nullable_disc_env) -> None:
        got = await self._values(nullable_disc_env, "greatest(max(orders.amount), max(orders.disc))")
        assert got[2] == pytest.approx(20.0)
        assert [got[i] for i in (1, 3, 4)] == [None, None, None]

    async def test_least_is_null_on_a_null_argument(self, nullable_disc_env) -> None:
        got = await self._values(nullable_disc_env, "least(max(orders.amount), max(orders.disc))")
        assert got[2] == pytest.approx(5.0)
        assert [got[i] for i in (1, 3, 4)] == [None, None, None]

    async def test_trunc_executes(self, nullable_disc_env) -> None:
        """DuckDB ``TRUNC`` toward zero on a live server."""
        result = await nullable_disc_env.execute(query=SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="count(orders.*)", alias="n")],
            filters=["trunc(orders.amount) == 10"],
        ))
        assert result.data[0]["n"] == 1
        assert "TRUNC(" in (result.sql or ""), result.sql


# --------------------------------------------------------------------------- #
# Schema drift (``validate_datasets``) against live DDL mutations
# --------------------------------------------------------------------------- #
def _find(name: str, entries: list[DriftReportEntry]) -> DriftReportEntry | None:
    for e in entries:
        if e.dataset_name == name:
            return e
    return None


class SchemaDriftChecks:
    @pytest.fixture
    def duckdb_drift_env(self, family: FamilyProvider, tmp_path: Path) -> tuple[SlayerQueryEngine, str]:
        """A per-test namespace + persisted SlayerDatasets for orders/customers/products; yields its namespace."""
        namespace = fresh_namespace("drift")
        family.run(namespace, [
            """
        CREATE TABLE customers (
            id INTEGER PRIMARY KEY,
            region VARCHAR NOT NULL
        );
            """,
            """
        CREATE TABLE orders (
            id INTEGER PRIMARY KEY,
            amount DECIMAL(10,2) NOT NULL,
            status VARCHAR NOT NULL,
            customer_id INTEGER REFERENCES customers(id)
        );
            """,
            # A standalone table with no FK relationships — used by the drop-column
            # test, since DuckDB's ALTER blocks columns whose later siblings carry
            # an index (FK-generated or otherwise).
            """
        CREATE TABLE products (
            id INTEGER PRIMARY KEY,
            sku VARCHAR NOT NULL,
            description VARCHAR
        );
            """,
            "INSERT INTO products VALUES (1, 'A1', 'thing')",
            insert("customers", [(1, "US"), (2, "EU")]),
            insert("orders", [(1, 100, "completed", 1), (2, 200, "pending", 2)]),
        ])
        storage = family_storage(family, namespace, tmp_path / "storage", name="dduckdb", datasets=[
            SlayerDataset(
                name="customers",
                source="customers",
                data_source="dduckdb",
                fields=[
                    DatasetField(
                        name="id", expression="id", datatype=DataType.FLOAT
                    ),
                    DatasetField(name="region", expression="region", datatype=DataType.STRING),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="products",
                source="products",
                data_source="dduckdb",
                fields=[
                    DatasetField(
                        name="id", expression="id", datatype=DataType.FLOAT
                    ),
                    DatasetField(name="sku", expression="sku", datatype=DataType.STRING),
                    DatasetField(
                        name="description",
                        expression="description",
                        datatype=DataType.STRING,
                    ),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="orders",
                source="orders",
                data_source="dduckdb",
                fields=[
                    DatasetField(
                        name="id", expression="id", datatype=DataType.FLOAT
                    ),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                    DatasetField(name="status", expression="status", datatype=DataType.STRING),
                    DatasetField(
                        name="customer_id",
                        expression="customer_id",
                        datatype=DataType.FLOAT,
                    ),
                ], primary_key=['id'],
                relationships=[
                    DatasetRelationship(
                        to="customers",
                        from_columns=["customer_id"], to_columns=["id"],
                    ),
                ],
            ),
        ])
        engine = SlayerQueryEngine(storage=storage)
        return engine, namespace

    async def test_no_drift_returns_empty(self, duckdb_drift_env: tuple[SlayerQueryEngine, Any]) -> None:
        engine, _ = duckdb_drift_env
        result = await engine.validate_datasets(data_source="dduckdb")
        assert result == []

    async def test_sql_model_typed_columns_do_not_report_false_drift(
        self, duckdb_drift_env: tuple[SlayerQueryEngine, Any],
    ) -> None:
        engine, _ = duckdb_drift_env
        await engine.storage.save_dataset(
            SlayerDataset(
                name="typed_sql",
                data_source="dduckdb",
                source=(
                    "SELECT 7::INTEGER AS qty, TRUE AS active, "
                    "TIMESTAMP '2026-01-02 03:04:05' AS occurred_at, "
                    "'ok'::VARCHAR AS label"
                ),
                fields=[
                    DatasetField(name="qty", datatype=DataType.INTEGER),
                    DatasetField(name="active", datatype=DataType.BOOLEAN),
                    DatasetField(name="occurred_at", datatype=DataType.DATETIME),
                    DatasetField(name="label", datatype=DataType.STRING),
                ],
            )
        )

        result = await engine.validate_datasets(data_source="dduckdb")

        assert result == []

    async def test_drop_column_yields_edit_model_delete(
        self, family: FamilyProvider, duckdb_drift_env: tuple[SlayerQueryEngine, Any],
    ) -> None:
        engine, namespace = duckdb_drift_env
        # DuckDB rejects ALTER on tables with FK relationships, so use the
        # standalone ``products`` table and drop the trailing ``description``
        # column (no later-positioned indexes to block the operation).
        family.run(namespace, ["ALTER TABLE products DROP COLUMN description"])

        result = await engine.validate_datasets(data_source="dduckdb")
        entry = _find("products", result)
        assert isinstance(entry, EditDatasetDelete)
        assert "description" in entry.remove.fields

    async def test_drop_table_yields_whole_model_delete(
        self, family: FamilyProvider, duckdb_drift_env: tuple[SlayerQueryEngine, Any],
    ) -> None:
        engine, namespace = duckdb_drift_env
        family.run(namespace, ["DROP TABLE products"])

        result = await engine.validate_datasets(data_source="dduckdb")
        entry = _find("products", result)
        assert isinstance(entry, WholeDatasetDelete)
