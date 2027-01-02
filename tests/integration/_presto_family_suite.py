"""The Presto-family live suite: every check Trino and Presto share, driven by the engine's ``Family`` profile.

A suite module defines a session fixture ``server`` (a running ``Server``), imports the fixtures below and subclasses
each ``*Checks`` class as ``Test<Engine>…``. Each module seeds its own ``memory`` schemas; the ``memory`` connector
has no primary or foreign keys, so relationships are hand-declared.
"""

from __future__ import annotations

import contextlib
import logging
import math
import re
import statistics
import time
import uuid
from collections import Counter
from collections.abc import Generator, Iterable, Iterator, Mapping
from datetime import date, datetime, time as time_of_day, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, ClassVar, Optional

import pytest
import sqlalchemy as sa
from pydantic import BaseModel, ConfigDict
from sqlalchemy import event
from sqlglot import exp

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.core.source_names import ossie_spelling
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient, get_result_column_types_sync, render_type_probe
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.live_schema.schema_drift import validate_datasource
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects import trino as trino_dialect_module
from slayer.sql.dialects.reflection import TableLocation
from slayer.storage.yaml_storage import YAMLStorage
from testcontainers.core.network import Network
from testcontainers.mysql import MySqlContainer
from testcontainers.postgres import PostgresContainer
from tests._array_agg_fixtures import check_array_agg
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._array_agg_fixtures import orders_statements as array_agg_statements
from tests._cast_fixtures import (
    check_author_casts,
    check_boolean_casts,
    check_decimal_cast_dimension_and_filter,
    check_many_decimal_casts,
    check_shifted_text_casts,
    check_try_cast_targets,
)
from tests._dev1737_fixtures import (
    DateCase,
    all_datasets,
    assert_case,
    assert_value,
    check_server_scenarios,
    matrix_cases,
    matrix_query,
    server_seed_statements,
    sql_literal,
)
from tests._dev2000_fixtures import (
    DS as ZONES_DS,
    DST_NAIVE,
    HOURLY_COUNT,
    HOURLY_START,
    NY,
    ROWS as ZONE_ROWS,
    Table,
    amount,
    by_id,
    day,
    default_datasets as zone_datasets,
    default_tables as zone_tables,
    local,
    m,
    naive,
    q,
    to_zone,
)
from tests._dev2018_fixtures import (
    check_bucket_matrix,
    check_mixed,
    server_datasets as logical_type_datasets,
    server_statements as logical_type_statements,
    with_granularities as logical_type_granularities,
)
from tests._dev2120_fixtures import (
    LIB,
    check_library,
    contractors_dataset,
    contractors_statements,
    lib_dataset,
    server_table_statements as dev2120_table_statements,
)
from tests._dev2137_fixtures import assignments_dataset, assignments_statements, check_lists
from tests._dev2457_fixtures import server_statements as window_statements, window_datasets
from tests.integration._conditioned_suite import (
    check_boundary,
    check_points,
    check_query_backed_hop,
    check_tiers,
    server_statements as conditioned_statements,
    suite_datasets as conditioned_datasets,
)
from tests._to_many_restrictions import (
    SCENARIOS as TO_MANY_SCENARIOS,
    run_scenario,
    server_statements as to_many_statements,
    suite_datasets as to_many_datasets,
)
from tests._dev2457_matrix import CASE_IDS as WINDOW_CASE_IDS, CASES as WINDOW_CASES, WindowCase, check_case
from tests._non_null_ingestion import NonNullIngestionChecks, NonNullSeed
from tests._dotted_schema import (
    DottedSchemaChecks,
    Seed,
    check_answers_without_drift,
    cli_ingest,
    dotted_orders,
)
from tests._engine_helpers import disposable_engine
from tests._exact_decimal_fixtures import big_dataset, check_decimal_scenarios, decimal_statements
from tests._list_mixed_numbers import check_mixed_numbers, mixed_numbers_dataset, mixed_numbers_statements
from tests._reserved_alias_probe import keyword_universe, sa_statement_fails, unquoted_alias_failures
from tests.integration import _dev2458_matrix as dev2458
from tests.integration._consecutive_periods_calendar import (
    CALENDAR_CASES,
    assert_calendar_streak,
    seed_statements,
    streak_dataset,
)
from tests.integration._dev2015_server import check_all, server_datasets, server_datasets_ts, server_statements, with_granularities
from tests.integration._json_cells import check_json_cells
from tests.integration._one_request import PATHS, assert_one_request_each, run_three

CATALOG = "memory"
DOTTED_CATALOG = "dotted"
DS = "testpf"
_AMOUNTS = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
_CUSTOMER_IDS = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]


# ---------------------------------------------------------------------------
# The engine profile and its running server
# ---------------------------------------------------------------------------


class Family(BaseModel):
    """What differs between Presto-family engines; a suite module subclasses it with its container and driver."""

    model_config = ConfigDict(frozen=True)

    name: str
    display: str
    timestamp: str
    timestamp_tz: str
    #: ``(id, stored timestamp text, its epoch)``: the finest fraction the engine holds.
    epoch_rows: tuple[tuple[int, str, float], ...]
    #: The finest time-of-day literal the engine holds, and its value.
    time_literal: tuple[str, time_of_day]
    #: Fractional-second digits a timestamp holds.
    fraction_digits: int
    #: The catalog the commented tables are seeded in.
    comments_catalog: str
    engine_kwargs: Mapping[str, Any] = {}

    def url(self, server: Server, *, catalog: str = CATALOG, schema: Optional[str] = None) -> str:
        path = f"{catalog}/{schema}" if schema else catalog
        return f"{self.name}://{server.user}@{server.host}:{server.port}/{path}"

    def datasource(self, server: Server, *, schema: str, catalog: str = CATALOG, name: str = DS) -> DatasourceConfig:
        raise NotImplementedError

    def comment_statements(self) -> list[str]:
        """``orders`` commented ``All orders`` with ``amount`` commented ``Order amount``; ``customers`` bare."""
        raise NotImplementedError

    def session_property(self, dbapi_connection: Any, name: str) -> Optional[str]:
        """The session property the driver connection's next statement carries."""
        raise NotImplementedError

    def start(self, *, config_dir: Path, catalogs: Mapping[str, str], network: Any = None,
              ) -> contextlib.AbstractContextManager[Server]:
        raise NotImplementedError

    @property
    def mode_a_dialect(self) -> str:
        return self.name.upper()


class Server(BaseModel):
    """A running engine."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    family: Family
    host: str
    port: int
    user: str

    def run(self, statements: Iterable[str], *, schema: Optional[str] = None, catalog: str = CATALOG,
            ) -> list[list[Any]]:
        """Run ``statements`` in order on a raw driver cursor; the last one's rows."""
        rows: list[list[Any]] = []
        with disposable_engine(self.family.url(self, catalog=catalog, schema=schema),
                               **self.family.engine_kwargs) as engine:
            raw = engine.raw_connection()
            try:
                cursor = raw.cursor()
                for statement in statements:
                    cursor.execute(statement)
                    rows = [list(r) for r in cursor.fetchall()]
            finally:
                raw.close()
        return rows

    def datasource(self, schema: str, *, catalog: str = CATALOG, name: str = DS) -> DatasourceConfig:
        return self.family.datasource(self, schema=schema, catalog=catalog, name=name)

    def url_datasource(self, schema: str, *, catalog: str = CATALOG, name: str = DS) -> DatasourceConfig:
        return DatasourceConfig(name=name, type=self.family.name,
                                connection_string=self.family.url(self, catalog=catalog, schema=schema))

    def dialect(self) -> Any:
        return dialect_for_ds_type(self.family.name)


def _drop_schema(server: Server, schema: str, *, catalog: str = CATALOG) -> None:
    engine_factory.reset_cache()
    tables = server.run([f"SHOW TABLES FROM {catalog}.{schema}"], catalog=catalog)
    server.run([
        *(f"DROP TABLE {catalog}.{schema}.{table}" for (table,) in tables),
        f"DROP SCHEMA {catalog}.{schema}",
    ], catalog=catalog)


@contextlib.contextmanager
def seeded_schema(server: Server, statements: Iterable[str], *, catalog: str = CATALOG) -> Generator[str]:
    schema = f"test_{uuid.uuid4().hex[:12]}"
    server.run([f"CREATE SCHEMA {catalog}.{schema}"], catalog=catalog)
    try:
        server.run(statements, schema=schema, catalog=catalog)
        yield schema
    finally:
        _drop_schema(server, schema, catalog=catalog)


def _storage(base_dir: str, datasource: DatasourceConfig, datasets: Iterable[SlayerDataset]) -> YAMLStorage:
    storage = YAMLStorage(base_dir=base_dir)
    run_sync(storage.save_datasource(datasource))
    for model in datasets:
        run_sync(storage.save_dataset(model))
    return storage


def _mode_a(server: Server, expression: str) -> ExpressionObject:
    return ExpressionObject(nonportable_dialects=[DialectEntry(dialect=server.family.mode_a_dialect, expression=expression)])


def _orders_rows(rows: Iterable[tuple[int, str, float, int, str]]) -> str:
    return ", ".join(
        f"({i}, '{status}', {amount}, {customer}, TIMESTAMP '{ts}', DATE '{ts[:10]}')"
        for i, status, amount, customer, ts in rows
    )


# ---------------------------------------------------------------------------
# Base orders / customers
# ---------------------------------------------------------------------------

BASE_ORDERS = [
    (1, "completed", 100.0, 1, "2024-01-15 10:00:00"),
    (2, "completed", 200.0, 1, "2024-01-20 11:00:00"),
    (3, "pending", 50.0, 2, "2024-02-10 09:00:00"),
    (4, "completed", 150.0, 2, "2024-02-15 14:00:00"),
    (5, "cancelled", 75.0, 3, "2024-03-01 08:00:00"),
    (6, "pending", 300.0, 3, "2024-03-10 16:00:00"),
]
_PCT_AMOUNTS = [100.0, 200.0, 50.0, 150.0, 300.0, 25.0, 10.01]
#: ``pages``: status → rows; by count descending, then status: c, a, d, b (by status alone: a, b, c, d).
_PAGES = {"a": 2, "b": 1, "c": 3, "d": 2}
#: ``instants``: id → created_at, at millisecond precision.
_INSTANTS = {1: "2024-01-15 10:00:00.000", 2: "2024-01-15 10:00:00.500"}
_RECENT = 3  # the ``instants`` row created a day before the seed ran
_FRACTION = re.compile(r"\d{2}:\d{2}:\d{2}\.(\d+)")


def _base_seed(family: Family) -> list[str]:
    pages = [(status, n) for status, count in _PAGES.items() for n in range(count)]
    return [
        "CREATE TABLE customers (id INTEGER, name VARCHAR, region VARCHAR)",
        "CREATE TABLE orders (id INTEGER, status VARCHAR, amount DOUBLE, customer_id INTEGER, "
        f"created_at {family.timestamp}, created_on DATE)",
        "INSERT INTO customers VALUES (1, 'Acme Corp', 'US'), (2, 'Globex', 'EU'), (3, 'Initech', 'US')",
        f"INSERT INTO orders VALUES {_orders_rows(BASE_ORDERS)}",
        "CREATE TABLE pct_amounts (id INTEGER, amount DOUBLE)",
        "INSERT INTO pct_amounts VALUES " + ", ".join(f"({i}, {a})" for i, a in enumerate(_PCT_AMOUNTS, start=1)),
        "CREATE TABLE pages (id INTEGER, status VARCHAR)",
        "INSERT INTO pages VALUES " + ", ".join(f"({i}, '{s}')" for i, (s, _) in enumerate(pages, start=1)),
        f"CREATE TABLE instants (id INTEGER, created_at {family.timestamp})",
        "INSERT INTO instants VALUES " + ", ".join(f"({i}, TIMESTAMP '{ts}')" for i, ts in _INSTANTS.items())
        + f", ({_RECENT}, CAST(current_timestamp AS {family.timestamp}) - INTERVAL '1' DAY)",
        *seed_statements(
            timestamp_type=family.timestamp, text_type="VARCHAR", float_type="DOUBLE", typed_temporals=True,
        ),
    ]


def _base_datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(
            name="orders", source="orders", data_source=DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
                DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
                DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                DatasetField(name="created_on", expression="created_on", datatype=DataType.DATE),
                DatasetField(name="total", expression="amount", datatype=DataType.FLOAT),
                DatasetField(name="avg_amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        ),
        SlayerDataset(
            name="customers", source="customers", data_source=DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="region", expression="region", datatype=DataType.STRING),
            ], primary_key=['id'],
        ),
        SlayerDataset(
            name="pct_amounts", source="pct_amounts", data_source=DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        ),
        SlayerDataset(
            name="pages", source="pages", data_source=DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
            ], primary_key=['id'],
        ),
        SlayerDataset(
            name="instants", source="instants", data_source=DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            ], primary_key=['id'],
        ),
        streak_dataset(DS),
    ]


@pytest.fixture(scope="module")
def base_storage(server: Server, tmp_path_factory) -> Iterator[tuple[YAMLStorage, str]]:
    with seeded_schema(server, _base_seed(server.family)) as schema:
        storage = _storage(str(tmp_path_factory.mktemp("pf_env")), server.datasource(schema), _base_datasets())
        yield storage, schema


@pytest.fixture
def base_env(base_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=base_storage[0])


async def _count_by(engine: SlayerQueryEngine, *, dimension: str, **query: Any) -> dict[Any, int]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        "dimensions": [f"orders.{dimension}"], **query,
    }))
    return {r[f"orders.{dimension}"]: int(r["n"]) for r in resp.data}


async def _week_buckets(engine: SlayerQueryEngine, *, field: str, granularity: str) -> dict[str, int]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        "time_dimensions": [{"field": f"orders.{field}", "granularity": granularity}],
    }))
    return {str(r[f"orders.{field}"])[:10]: int(r["n"]) for r in resp.data}


class QueriesChecks:
    async def test_try_cast_integer_targets(self, base_env: SlayerQueryEngine) -> None:
        await check_try_cast_targets(base_env, dataset="orders")

    async def test_author_casts(self, base_env: SlayerQueryEngine) -> None:
        await check_author_casts(base_env, dataset="orders")
        await check_boolean_casts(base_env, dataset="orders")

    async def test_shifted_text_casts(self, base_env: SlayerQueryEngine) -> None:
        await check_shifted_text_casts(base_env, dataset="orders")

    async def test_decimal_cast_dimension_and_filter(self, base_env: SlayerQueryEngine) -> None:
        await check_decimal_cast_dimension_and_filter(base_env, dataset="orders")

    async def test_many_decimal_casts_in_one_query(self, base_env: SlayerQueryEngine) -> None:
        await check_many_decimal_casts(base_env, dataset="orders")

    async def test_count_all(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
        }))
        assert result.row_count == 1
        assert result.data[0]["orders._count"] == 6

    async def test_regex_literal_extension_column(self, base_env: SlayerQueryEngine, server: Server) -> None:
        """A ``(?:...)`` regex literal and a ``%`` LIKE pattern execute verbatim."""
        orders = await base_env.storage.get_dataset("orders")
        assert orders is not None
        await base_env.storage.save_dataset(orders.model_copy(update={"name": "orders_rx", "fields": [
            *orders.fields, DatasetField(name="rx", expression=_mode_a(server, "CASE WHEN status LIKE '%pend%' OR status = '(?i)(?:too complicated|too complex)' THEN 1 ELSE 0 END"), datatype=DataType.FLOAT),
        ]}))
        query = SlayerQuery(
            population="orders_rx",
            dimensions=[QueryDimension(field="orders_rx.rx")],
            metrics=[QueryMetric(metric="count(orders_rx.*)")],
        )
        result = await base_env.execute(query=query)
        assert {int(r["orders_rx.rx"]): r["orders_rx._count"] for r in result.data} == {1: 2, 0: 4}

    async def test_sum_measure(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "sum(orders.total)"}],
        }))
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(875.0)

    async def test_string_hygiene_functions_execute(self, base_env: SlayerQueryEngine) -> None:
        for filt in ("lower(orders.status) = 'completed'", "substr(orders.status, 1, 4) = 'comp'"):
            result = await base_env.execute(query=SlayerQuery.model_validate({
                "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": [filt],
            }))
            assert result.data[0]["orders._count"] == 3, result.sql

    async def test_trunc_truncates_toward_zero(self, base_env: SlayerQueryEngine) -> None:
        for filt, expected in (("trunc(orders.total) >= 100", 4), ("trunc(orders.total / 40.0) == 2", 1)):
            result = await base_env.execute(query=SlayerQuery.model_validate({
                "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": [filt],
            }))
            assert result.data[0]["orders._count"] == expected, result.sql

    async def test_avg_measure(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "avg(orders.avg_amount)"}],
        }))
        assert float(result.data[0]["orders.avg_amount_avg"]) == pytest.approx(875.0 / 6)

    async def test_group_by_status(self, base_env: SlayerQueryEngine) -> None:
        assert await _count_by(base_env, dimension="status") == {"completed": 3, "pending": 2, "cancelled": 1}

    async def test_filter_equals(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": ["orders.status == 'completed'"],
        }))
        assert result.data[0]["orders._count"] == 3

    async def test_filter_gt(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": ["orders.total > 100"],
        }))
        assert result.data[0]["orders._count"] == 3

    async def test_composite_filter(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.status == 'completed' or orders.status == 'pending'"],
        }))
        assert result.data[0]["orders._count"] == 5

    async def test_order_by_desc(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        }))
        assert result.data[0]["orders.status"] == "completed"

    async def test_limit(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"], "limit": 2,
        }))
        assert result.row_count == 2

    async def test_limit_offset(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "orders.status", "direction": "asc"}], "limit": 2, "offset": 1,
        }))
        assert [r["orders.status"] for r in result.data] == ["completed", "pending"]

    async def test_multiple_measures(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.total)"}],
            "dimensions": ["orders.status"],
        }))
        completed = next(r for r in result.data if r["orders.status"] == "completed")
        assert completed["orders._count"] == 3
        assert float(completed["orders.total_sum"]) == pytest.approx(450.0)

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_month_granularity(self, base_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(base_env, field=column, granularity="month") == {
            "2024-01-01": 2, "2024-02-01": 2, "2024-03-01": 2,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_granularity(self, base_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(base_env, field=column, granularity="week") == {
            "2024-01-15": 2, "2024-02-05": 1, "2024-02-12": 1, "2024-02-26": 1, "2024-03-04": 1,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_sunday_granularity(self, base_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(base_env, field=column, granularity="week_sunday") == {
            "2024-01-14": 2, "2024-02-04": 1, "2024-02-11": 1, "2024-02-25": 1, "2024-03-10": 1,
        }

    async def test_time_dimension_with_date_range(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_at", "granularity": "month",
                "date_range": ["2024-01-01", "2024-02-28"],
            }],
        }))
        assert sum(r["orders._count"] for r in result.data) == 4

    async def test_date_range_on_date_column(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_on", "granularity": "day",
                "date_range": ["2024-02-10", "2024-03-01"],
            }],
        }))
        assert sum(r["orders._count"] for r in result.data) == 3

    async def test_time_shift_with_date_range(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery(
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
        ))
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(375.0)
        assert float(result.data[0]["prev_month"]) == pytest.approx(200.0)

    async def test_consecutive_periods_with_boolean_predicate(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[
                QueryMetric(metric="sum(orders.total)"),
                QueryMetric(metric="consecutive_periods(sum(orders.total) > 200)", alias="positive_run"),
            ],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert [r["positive_run"] for r in result.data] == [1, 0, 1]

    @pytest.mark.parametrize("column,granularity", CALENDAR_CASES)
    async def test_consecutive_periods_breaks_on_calendar_gap(
        self, base_env: SlayerQueryEngine, column: str, granularity: str,
    ) -> None:
        await assert_calendar_streak(base_env, field=column, granularity=granularity)

    async def test_change_with_date_range(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
                date_range=["2024-03-01", "2024-03-31"],
            )],
            metrics=[QueryMetric(metric="sum(orders.total)"), QueryMetric(metric="change(sum(orders.total))", alias="amount_change")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 1
        assert float(result.data[0]["amount_change"]) == pytest.approx(175.0)

    async def test_change_pct_with_date_range(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
                date_range=["2024-03-01", "2024-03-31"],
            )],
            metrics=[QueryMetric(metric="sum(orders.total)"), QueryMetric(metric="change_pct(sum(orders.total))", alias="pct")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 1
        assert float(result.data[0]["pct"]) == pytest.approx(0.875)

    async def test_multiple_date_range_shifts(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery(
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
        ))
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(200.0)
        assert float(result.data[0]["prev"]) == pytest.approx(300.0)
        assert float(result.data[0]["next"]) == pytest.approx(375.0)


class InvariantsChecks:
    async def test_sum_of_grouped_counts_equals_total(self, base_env: SlayerQueryEngine) -> None:
        total = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
        }))
        grouped = await _count_by(base_env, dimension="status")
        assert sum(grouped.values()) == total.data[0]["orders._count"] == 6

    async def test_adding_a_measure_keeps_rows(self, base_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"],
                "metrics": [{"metric": f} for f in measures],
            })

        narrow = await base_env.execute(query=query("count(orders.*)"))
        wide = await base_env.execute(query=query("count(orders.*)", "sum(orders.total)", "median(orders.total)"))
        assert wide.row_count == narrow.row_count == 3
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {
            r["orders.status"]: r["orders._count"] for r in narrow.data
        }


# ---------------------------------------------------------------------------
# Pages past the first (spec: queries/result-order › Presto pages without an OFFSET clause)
# ---------------------------------------------------------------------------


class PagingChecks:
    async def test_a_page_past_the_first(self, base_env: SlayerQueryEngine) -> None:
        resp = await base_env.execute(SlayerQuery.model_validate({
            "population": "pages", "dimensions": ["pages.status"], "limit": 2, "offset": 1,
        }))
        assert [r["pages.status"] for r in resp.data] == ["b", "c"], resp.sql

    async def test_an_offset_with_an_explicit_order(self, base_env: SlayerQueryEngine) -> None:
        resp = await base_env.execute(SlayerQuery.model_validate({
            "population": "pages", "dimensions": ["pages.status"], "metrics": [{"metric": "count(*)", "alias": "n"}],
            "order": [{"field": "n", "direction": "desc"}, {"field": "pages.status", "direction": "asc"}],
            "limit": 1, "offset": 2,
        }))
        assert [(r["pages.status"], int(r["n"])) for r in resp.data] == [("d", 2)], resp.sql

    async def test_an_offset_without_a_limit(self, base_env: SlayerQueryEngine) -> None:
        resp = await base_env.execute(SlayerQuery.model_validate({
            "population": "pages", "dimensions": ["pages.status"],
            "order": [{"field": "pages.status", "direction": "desc"}], "offset": 2,
        }))
        assert [r["pages.status"] for r in resp.data] == ["b", "a"], resp.sql

    async def test_an_offset_in_the_final_stage(self, base_env: SlayerQueryEngine) -> None:
        inner = SlayerQuery.model_validate({
            "name": "by_status", "population": "pages", "dimensions": ["pages.status"],
            "metrics": [{"metric": "count(*)", "alias": "n"}],
        })
        outer = SlayerQuery.model_validate({
            "population": "by_status", "dimensions": ["by_status.status"],
            "order": [{"field": "by_status.status", "direction": "asc"}], "limit": 2, "offset": 1,
        })
        resp = await base_env.execute([inner, outer])
        assert [r["by_status.status"] for r in resp.data] == ["b", "c"], resp.sql


# ---------------------------------------------------------------------------
# Median / percentile
# ---------------------------------------------------------------------------


class MedianPercentileChecks:
    async def test_median_and_percentiles_are_exact(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [
                {"metric": "median(orders.total)", "alias": "p50"},
                {"metric": "percentile(orders.total, p=0.9)", "alias": "p90"},
                {"metric": "percentile(orders.total, p=0.25)", "alias": "p25"},
            ],
        }))
        row = result.data[0]
        assert (float(row["p50"]), float(row["p90"]), float(row["p25"])) == pytest.approx((125.0, 250.0, 81.25))

    async def test_grouped_median_is_exact(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "median(orders.total)", "alias": "p50"}],
        }))
        by_status = {r["orders.status"]: float(r["p50"]) for r in result.data}
        assert by_status == pytest.approx({"completed": 150, "pending": 175, "cancelled": 75})

    async def test_p90_is_interpolated(self, base_env: SlayerQueryEngine) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "pct_amounts", "metrics": [{"metric": "percentile(pct_amounts.amount, p=0.9)", "alias": "p90"}],
        }))
        assert float(result.data[0]["p90"]) == pytest.approx(240.0)

    async def test_emits_no_approx_percentile(self, base_env: SlayerQueryEngine) -> None:
        dry = await base_env.execute(
            query=SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "median(orders.total)"}],
            }), dry_run=True,
        )
        assert dry.sql is not None
        assert "APPROX_PERCENTILE" not in dry.sql.upper()


@pytest.fixture(scope="module")
def dev2458_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, dev2458.statements(dialect=server.family.name)) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_dev2458")), server.datasource(schema),
                       dev2458.datasets(data_source=DS))


class DistinctAndPercentilesChecks:
    """Spec: aggregations/distinct-and-percentiles — the ordered-set split's discrete pick and native approx_percentile."""

    @pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_types], ids=lambda c: c.__name__)
    async def test_matrix(self, dev2458_storage, check) -> None:
        await dev2458.run_check(check, storage=dev2458_storage)


class StatAggregationsChecks:
    @pytest.mark.parametrize("formula,expected", [
        ("stddev_samp(orders.total)", statistics.stdev(_AMOUNTS)),
        ("stddev_pop(orders.total)", statistics.pstdev(_AMOUNTS)),
        ("var_samp(orders.total)", statistics.variance(_AMOUNTS)),
        ("var_pop(orders.total)", statistics.pvariance(_AMOUNTS)),
        ("corr(orders.total, other=orders.customer_id)", statistics.correlation(_AMOUNTS, _CUSTOMER_IDS)),
        ("covar_samp(orders.total, other=orders.customer_id)", statistics.covariance(_AMOUNTS, _CUSTOMER_IDS)),
        (
            "covar_pop(orders.total, other=orders.customer_id)",
            statistics.covariance(_AMOUNTS, _CUSTOMER_IDS) * (len(_AMOUNTS) - 1) / len(_AMOUNTS),
        ),
    ])
    async def test_native_statistic(self, base_env: SlayerQueryEngine, formula: str, expected: float) -> None:
        result = await base_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": formula, "alias": "v"}],
        }))
        assert float(result.data[0]["v"]) == pytest.approx(expected, rel=1e-6)

    async def test_approx_distinct(self, base_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count_distinct_approx(orders.customer_id)", "alias": "v"}],
        })
        result = await base_env.execute(query=query)
        assert int(result.data[0]["v"]) == 3
        assert "APPROX_DISTINCT(" in (result.sql or "").upper()


# ---------------------------------------------------------------------------
# Cross-dataset + multistage (hand-declared relationships)
# ---------------------------------------------------------------------------

_CROSS_ORDERS = [
    (1, "completed", 100.0, 1, "2024-01-15 10:00:00"),
    (2, "completed", 200.0, 1, "2024-01-20 11:00:00"),
    (3, "pending", 50.0, 2, "2024-02-10 09:00:00"),
    (4, "completed", 150.0, 2, "2024-02-15 14:00:00"),
    (5, "completed", 300.0, 3, "2024-03-01 08:00:00"),
    (6, "pending", 25.0, 1, "2024-03-10 16:00:00"),
]


@pytest.fixture
def cross_dataset_env(server: Server, tmp_path) -> Iterator[SlayerQueryEngine]:
    seed = [
        "CREATE TABLE customers (id INTEGER, name VARCHAR, region VARCHAR, score DOUBLE)",
        "CREATE TABLE orders (id INTEGER, status VARCHAR, amount DOUBLE, customer_id INTEGER, "
        f"created_at {server.family.timestamp}, created_on DATE)",
        "INSERT INTO customers VALUES (1, 'Alice', 'US', 90.0), (2, 'Bob', 'EU', 60.0), (3, 'Charlie', 'US', 80.0)",
        f"INSERT INTO orders VALUES {_orders_rows(_CROSS_ORDERS)}",
    ]
    with seeded_schema(server, seed) as schema:
        storage = _storage(str(tmp_path), server.datasource(schema), [
            SlayerDataset(
                name="orders", source="orders", data_source=DS, default_time_dimension="created_at",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="status", expression="status", datatype=DataType.STRING),
                    DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
                    DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                    DatasetField(name="total", expression="amount", datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
            ),
            SlayerDataset(
                name="customers", source="customers", data_source=DS,
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="name", expression="name", datatype=DataType.STRING),
                    DatasetField(name="region", expression="region", datatype=DataType.STRING),
                    DatasetField(name="avg_score", expression="score", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
        ])
        yield SlayerQueryEngine(storage=storage)


class CrossModelAndMultistageChecks:
    async def test_cross_model_measure(self, cross_dataset_env: SlayerQueryEngine) -> None:
        result = await cross_dataset_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="avg(customers.avg_score)")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 3
        assert [float(r["customers.avg_score_avg"]) for r in result.data] == pytest.approx([90.0, 60.0, 85.0])

    async def test_query_list_named(self, cross_dataset_env: SlayerQueryEngine) -> None:
        inner = SlayerQuery(
            name="monthly", population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        outer = SlayerQuery(population="monthly", metrics=[QueryMetric(metric="count(monthly.*)")])
        result = await cross_dataset_env.execute(query=[inner, outer])
        assert result.data[0]["monthly._count"] == 3

    async def test_create_model_from_query(self, cross_dataset_env: SlayerQueryEngine) -> None:
        source = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        saved = await cross_dataset_env.create_dataset_from_query(query=source, name="pf_monthly")
        assert saved.source_queries is not None
        result = await cross_dataset_env.execute(
            query=SlayerQuery(population="pf_monthly", metrics=[QueryMetric(metric="count(pf_monthly.*)")])
        )
        assert result.data[0]["pf_monthly._count"] == 3

    async def test_sql_dimension(self, cross_dataset_env: SlayerQueryEngine) -> None:
        result = await cross_dataset_env.execute(query=SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="CASE WHEN orders.amount > 100 THEN 'high' ELSE 'low' END", alias="tier")],
            metrics=[QueryMetric(metric="count(orders.*)")],
        ))
        assert {r["tier"]: r["orders._count"] for r in result.data} == {"high": 3, "low": 3}

    async def test_grouped_counts_across_join_sum_to_total(self, cross_dataset_env: SlayerQueryEngine) -> None:
        result = await cross_dataset_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        assert {r["customers.region"]: int(r["n"]) for r in result.data} == {"US": 4, "EU": 2}

    async def test_joined_measure_keeps_rows(self, cross_dataset_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"],
                "metrics": [{"metric": f} for f in measures],
            })

        narrow = await cross_dataset_env.execute(query=query("count(*)"))
        wide = await cross_dataset_env.execute(query=query("count(*)", "avg(customers.avg_score)"))
        assert wide.row_count == narrow.row_count == 2
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {"completed": 4, "pending": 2}


# ---------------------------------------------------------------------------
# Federation: one datasource joining Postgres and MySQL catalogs
# ---------------------------------------------------------------------------

_FED_CATALOGS = {
    "postgresql": "connector.name=postgresql\nconnection-url=jdbc:postgresql://pg:5432/fed\n"
                  "connection-user=slayer\nconnection-password=slayer\n",
    "mysql": "connector.name=mysql\nconnection-url=jdbc:mysql://mysql:3306\n"
             "connection-user=root\nconnection-password=root\n",
}
_FED_SEED = [
    "CREATE TABLE postgresql.public.customers (id INTEGER, name VARCHAR, region VARCHAR)",
    "INSERT INTO postgresql.public.customers VALUES (1, 'Acme Corp', 'US'), (2, 'Globex', 'EU'), (3, 'Initech', 'US')",
    "CREATE TABLE mysql.shop.orders (id INTEGER, status VARCHAR, amount DOUBLE, customer_id INTEGER)",
    "INSERT INTO mysql.shop.orders VALUES "
    + ", ".join(f"({i}, '{status}', {amount}, {customer})" for i, status, amount, customer, _ in BASE_ORDERS),
]


@pytest.fixture(scope="module")
def federation_env(server: Server, tmp_path_factory) -> Iterator[SlayerQueryEngine]:
    """An engine whose ``postgresql`` / ``mysql`` catalogs are live containers, as one SLayer datasource."""
    with Network() as network:
        postgres = PostgresContainer(
            "postgres:16-alpine", username="slayer", dbname="fed",
            password="slayer",  # NOSONAR(S2068) — testcontainer credentials, not real secrets
        ).with_network(network).with_network_aliases("pg")
        mysql = MySqlContainer(
            "mysql:8.0", dbname="shop",
            root_password="root",  # NOSONAR(S2068) — testcontainer credentials, not real secrets
        ).with_network(network).with_network_aliases("mysql")
        with postgres, mysql, server.family.start(
            config_dir=tmp_path_factory.mktemp("pf_fed_catalogs"), catalogs=_FED_CATALOGS, network=network,
        ) as fed:
            fed.run(_FED_SEED, catalog="postgresql")
            yield SlayerQueryEngine(storage=_storage(
                str(tmp_path_factory.mktemp("pf_fed")),
                fed.datasource("public", name="fed", catalog="postgresql"),
                [
                    SlayerDataset(
                        name="orders", source="mysql.shop.orders", data_source="fed",
                        fields=[
                            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                            DatasetField(name="status", expression="status", datatype=DataType.STRING),
                            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
                            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                        ], primary_key=['id'],
                        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
                    ),
                    SlayerDataset(
                        name="customers", source="postgresql.public.customers", data_source="fed",
                        fields=[
                            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                            DatasetField(name="region", expression="region", datatype=DataType.STRING),
                        ], primary_key=['id'],
                    ),
                ],
            ))
            engine_factory.reset_cache()


class FederationChecks:
    async def test_join_across_catalogs(self, federation_env: SlayerQueryEngine) -> None:
        result = await federation_env.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}, {"metric": "sum(orders.amount)", "alias": "revenue"}],
        }))
        assert {
            r["customers.region"]: (int(r["n"]), float(r["revenue"])) for r in result.data
        } == {"US": (4, 675.0), "EU": (2, 200.0)}

    async def test_grouped_counts_sum_to_total(self, federation_env: SlayerQueryEngine) -> None:
        grouped = await federation_env.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region", "orders.status"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        total = await federation_env.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        assert sum(int(r["n"]) for r in grouped.data) == int(total.data[0]["n"]) == len(BASE_ORDERS)


@pytest.fixture
def derived_chain_env(server: Server, tmp_path) -> Iterator[SlayerQueryEngine]:
    seed = [
        "CREATE TABLE b_tbl (id INTEGER, foo_raw DOUBLE)",
        "CREATE TABLE a_tbl (id INTEGER, bar DOUBLE, b_id INTEGER, raw_a DOUBLE)",
        "INSERT INTO b_tbl VALUES (1, 200.0), (2, 50.0)",
        "INSERT INTO a_tbl VALUES (10, 4.0, 1, 100.0), (11, 1.0, 2, 5.0)",
    ]
    with seeded_schema(server, seed) as schema:
        storage = _storage(str(tmp_path), server.datasource(schema), [
            SlayerDataset(
                name="b_tbl", data_source=DS, source="b_tbl",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="foo_raw", expression="foo_raw", datatype=DataType.FLOAT),
                    DatasetField(name="foo_normalized", expression=_mode_a(server, "foo_raw / 100.0"), datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="a_tbl", data_source=DS, source="a_tbl",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="bar", expression="bar", datatype=DataType.FLOAT),
                    DatasetField(name="b_id", expression="b_id", datatype=DataType.INTEGER),
                    DatasetField(name="raw_a", expression="raw_a", datatype=DataType.FLOAT),
                    DatasetField(name="ratio_using_derived", expression=_mode_a(server, "a_tbl.bar / b_tbl.foo_normalized"), datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="b_tbl", from_columns=["b_id"], to_columns=["id"])],
            ),
        ])
        yield SlayerQueryEngine(storage=storage)


async def test_cross_model_derived_columnsql(derived_chain_env: SlayerQueryEngine) -> None:
    response = await derived_chain_env.execute(SlayerQuery(
        population="a_tbl",
        dimensions=[QueryDimension(field="a_tbl.id"), QueryDimension(field="a_tbl.ratio_using_derived")],
        order=[OrderItem(field="a_tbl.id", direction="asc")],
    ))
    assert [float(r["a_tbl.ratio_using_derived"]) for r in response.data] == [pytest.approx(2.0)] * 2


# ---------------------------------------------------------------------------
# epoch (spec: queries/time-points › The epoch keeps milliseconds on Presto)
# ---------------------------------------------------------------------------


@pytest.fixture
def epoch_env(server: Server, tmp_path) -> Iterator[SlayerQueryEngine]:
    family = server.family
    seed = [f"CREATE TABLE ep (id INTEGER, ts {family.timestamp}, d DATE)",
            "INSERT INTO ep VALUES (1, TIMESTAMP '{}', DATE '1970-01-02'), (2, TIMESTAMP '{}', DATE '1969-12-31')".format(
                *(ts for _, ts, _ in family.epoch_rows))]
    with seeded_schema(server, seed) as schema:
        storage = _storage(str(tmp_path), server.datasource(schema), [SlayerDataset(
            name="ep", source="ep", data_source=DS, fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="ts", expression="ts", datatype=DataType.DATETIME),
                DatasetField(name="d", expression="d", datatype=DataType.DATE)], primary_key=['id'],
        )])
        yield SlayerQueryEngine(storage=storage)


async def epoch_keeps_sub_seconds(epoch_env: SlayerQueryEngine, server: Server) -> None:
    """A timestamp's epoch keeps every fractional digit the engine holds."""
    resp = await epoch_env.execute(SlayerQuery.model_validate({
        "population": "ep", "distinct_dimension_values": False,
        "dimensions": ["ep.id", {"field": "date_part('epoch', ep.ts)", "alias": "t"},
                       {"field": "date_part('epoch', ep.d)", "alias": "d"}],
    }))
    got = {int(r["ep.id"]): (float(r["t"]), float(r["d"])) for r in resp.data}
    (first, _, first_epoch), (second, _, second_epoch) = server.family.epoch_rows
    assert got == {first: (first_epoch, 86400.0), second: (second_epoch, -86400.0)}, resp.sql


# ---------------------------------------------------------------------------
# log10 / log2, windowed-field filter
# ---------------------------------------------------------------------------


@pytest.fixture
def log_env(server: Server, tmp_path) -> Iterator[SlayerQueryEngine]:
    seed = ["CREATE TABLE orders (id INTEGER, amount DOUBLE)", "INSERT INTO orders VALUES (1, 100.0), (2, 256.0), (3, 300.0)"]
    with seeded_schema(server, seed) as schema:
        storage = _storage(str(tmp_path), server.datasource(schema), [SlayerDataset(
            name="orders", source="orders", data_source=DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                DatasetField(name="log_amount", expression=_mode_a(server, "log10(amount)"), datatype=DataType.FLOAT),
                DatasetField(name="log2_amount", expression=_mode_a(server, "log2(amount)"), datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )])
        yield SlayerQueryEngine(storage=storage)


async def test_log10_log2_round_trip(log_env: SlayerQueryEngine) -> None:
    query = SlayerQuery.model_validate({
        "population": "orders",
        "metrics": [{"metric": "max(orders.log_amount)", "alias": "l10"}, {"metric": "max(orders.log2_amount)", "alias": "l2"}],
    })
    result = await log_env.execute(query)
    assert float(result.data[0]["l10"]) == pytest.approx(math.log10(300.0), rel=1e-9)
    assert float(result.data[0]["l2"]) == pytest.approx(math.log2(300.0), rel=1e-9)
    sql = (result.sql or "").lower().replace(" ", "")
    assert "log10(" in sql, result.sql
    assert "log2(" in sql, result.sql
    assert "log(10," not in sql, result.sql
    assert "log(2," not in sql, result.sql


@pytest.fixture
def planets_env(server: Server, tmp_path) -> Iterator[SlayerQueryEngine]:
    seed = [
        "CREATE TABLE planets (id INTEGER, name VARCHAR, mass DOUBLE)",
        "INSERT INTO planets VALUES (1, 'Mercury', 0.33), (2, 'Venus', 4.87), (3, 'Earth', 5.97), "
        "(4, 'Mars', 0.642), (5, 'Jupiter', 1898.0), (6, 'Saturn', 568.0)",
    ]
    with seeded_schema(server, seed) as schema:
        storage = _storage(str(tmp_path), server.datasource(schema), [SlayerDataset(
            name="planets", source="planets", data_source=DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="mass", expression="mass", datatype=DataType.FLOAT),
                DatasetField(name="rn", expression=_mode_a(server, "row_number() over (order by mass desc)"), datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )])
        yield SlayerQueryEngine(storage=storage)


async def test_filter_on_windowed_column(planets_env: SlayerQueryEngine) -> None:
    """A filter on a windowed field applies outside the materialised window."""
    query = SlayerQuery.model_validate({"population": "planets", "dimensions": ["planets.name"], "filters": ["planets.rn <= 3"]})
    result = await planets_env.execute(query)
    assert {r["planets.name"] for r in result.data} == {"Jupiter", "Saturn", "Earth"}


# ---------------------------------------------------------------------------
# Mode-A {var} escaping: string literals take '' doubling, backslash is literal
# ---------------------------------------------------------------------------

_ESC_ROWS = [(1, "a\\'b", 10.0), (2, "plain", 20.0), (3, 'say "hi"', 30.0), (4, "back\\slash", 40.0)]


@pytest.fixture(scope="module")
def esc_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    seed = [
        "CREATE TABLE esc (id INTEGER, status VARCHAR, amount DOUBLE)",
        "INSERT INTO esc VALUES " + ", ".join(f"({i}, {sql_literal(s)}, {a})" for i, s, a in _ESC_ROWS),
    ]
    with seeded_schema(server, seed) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_esc")), server.datasource(schema), [SlayerDataset(
            name="esc", source="esc", data_source=DS, filters=["status = '{v}'"],
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )])


class ModeAEscapingChecks:
    @pytest.mark.parametrize("value,expected", [("a\\'b", 10.0), ('say "hi"', 30.0), ("back\\slash", 40.0)])
    async def test_value_matches_only_its_row(self, esc_storage, value: str, expected: float) -> None:
        resp = await SlayerQueryEngine(storage=esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "sum(esc.amount)"}], "variables": {"v": value},
        }))
        assert resp.row_count == 1
        assert float(resp.data[0]["esc.amount_sum"]) == expected

    async def test_breakout_attempt_matches_nothing(self, esc_storage) -> None:
        resp = await SlayerQueryEngine(storage=esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "count(esc.*)"}], "variables": {"v": "x' OR '1'='1"},
        }))
        assert int(resp.data[0]["esc._count"]) == 0


# ---------------------------------------------------------------------------
# Ingestion (spec: database/execution › Presto ingestion imports comments)
# ---------------------------------------------------------------------------


def _ingest_seed(family: Family) -> list[str]:
    return [
        "CREATE TABLE customers (id INTEGER, name VARCHAR)",
        "CREATE TABLE orders (id INTEGER, customer_id BIGINT, quantity INTEGER, amount DOUBLE, "
        f"price DECIMAL(10, 2), status VARCHAR, created_at {family.timestamp}, "
        f"created_tz {family.timestamp_tz}, order_date DATE, is_paid BOOLEAN)",
        "INSERT INTO customers VALUES (1, 'Acme')",
        "INSERT INTO orders VALUES (1, 1, 5, 100.0, 9.99, 'completed', TIMESTAMP '2024-01-01 10:00:00', "
        "TIMESTAMP '2024-01-01 10:00:00 UTC', DATE '2024-01-01', TRUE)",
    ]


@pytest.fixture(scope="module")
def ingest_ds(server: Server) -> Iterator[DatasourceConfig]:
    with seeded_schema(server, _ingest_seed(server.family)) as schema:
        yield server.datasource(schema)


@pytest.fixture(scope="module")
def comments_ds(server: Server) -> Iterator[DatasourceConfig]:
    catalog = server.family.comments_catalog
    with seeded_schema(server, server.family.comment_statements(), catalog=catalog) as schema:
        yield server.datasource(schema, catalog=catalog)


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=sql_client, **kwargs)
    finally:
        await sql_client.aclose()
        sql_client.close()


def _ingested(ds: DatasourceConfig, name: str) -> SlayerDataset:
    return next(m for m in run_sync(_ingest(ds)) if m.name == name)


async def _stored_dumps(storage: YAMLStorage, *names: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for name in names:
        model = await storage.get_dataset(name)
        assert model is not None, name
        out[name] = model.model_dump()
    return out


class IngestionChecks:
    def test_column_types(self, ingest_ds) -> None:
        columns = {c.name: c for c in _ingested(ingest_ds, "orders").fields}
        assert {name: c.datatype for name, c in columns.items()} == {
            "id": DataType.INTEGER, "customer_id": DataType.INTEGER, "quantity": DataType.INTEGER,
            "amount": DataType.FLOAT, "price": DataType.DECIMAL, "status": DataType.STRING,
            "created_at": DataType.DATETIME, "created_tz": DataType.DATETIME_TZ,
            "order_date": DataType.DATE, "is_paid": DataType.BOOLEAN,
        }
        assert "DECIMAL" in (columns["price"].db_type or "").upper()

    def test_comments_imported(self, comments_ds) -> None:
        orders = _ingested(comments_ds, "orders")
        assert orders.description == "All orders"
        by_name = {c.name: c for c in orders.fields}
        assert by_name["amount"].description == "Order amount"
        assert by_name["status"].description is None
        assert _ingested(comments_ds, "customers").description is None

    def test_an_uncommented_table_has_no_description_and_no_comment_warning(
        self, ingest_ds, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Spec: database/execution › A connector without table properties."""
        with caplog.at_level(logging.WARNING):
            orders = _ingested(ingest_ds, "orders")
        assert orders.description is None
        warned = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
        assert not [w for w in warned if "comment" in w.lower() or "$properties" in w], warned

    def test_no_keys_or_joins_discovered(self, ingest_ds) -> None:
        orders = _ingested(ingest_ds, "orders")
        assert [c.name for c in orders.fields if c.name in orders.primary_key] == []
        assert orders.relationships == []

    async def test_reingest_is_idempotent(self, ingest_ds, tmp_path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(ingest_ds)
        engine = SlayerQueryEngine(storage=storage)
        client = engine.client_for(ingest_ds)
        try:
            await ingest_datasource_idempotent(datasource=ingest_ds, storage=storage, client=client)
            first = await _stored_dumps(storage, "orders", "customers")
            await ingest_datasource_idempotent(datasource=ingest_ds, storage=storage, client=client)
            assert await _stored_dumps(storage, "orders", "customers") == first
        finally:
            await engine.aclose()
            engine.close()


# ---------------------------------------------------------------------------
# Decimal native-type preservation
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def decimal_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    seed = [
        "CREATE TABLE decimal_orders (id INTEGER, amount DECIMAL(18, 2), short_amount DECIMAL(16, 4))",
        "INSERT INTO decimal_orders VALUES (1, DECIMAL '90071992547409.91', DECIMAL '900719925474.0992'), "
        "(2, DECIMAL '0.02', DECIMAL '0.0001')",
    ]
    with seeded_schema(server, seed) as schema:
        datasource = server.datasource(schema)
        yield _storage(
            str(tmp_path_factory.mktemp("pf_decimal")), datasource, [_ingested(datasource, "decimal_orders")],
        )


@pytest.mark.parametrize("measure,key,expected", [
    ("sum(decimal_orders.amount)", "decimal_orders.amount_sum", Decimal("90071992547409.93")),
    ("sum(decimal_orders.short_amount)", "decimal_orders.short_amount_sum", Decimal("900719925474.0993")),
])
async def test_decimal_sum_preserves_exact_value(decimal_storage, measure: str, key: str, expected: Decimal) -> None:
    engine = SlayerQueryEngine(storage=decimal_storage)
    query = SlayerQuery.model_validate({"population": "decimal_orders", "metrics": [{"metric": measure}]})
    result = await engine.execute(query=query)
    assert " AS DOUBLE" not in (result.sql or "").upper(), result.sql
    assert isinstance(result.data[0][key], Decimal)
    assert result.data[0][key] == expected


@pytest.fixture
def decimals_env(server: Server, tmp_path) -> Iterator[SlayerQueryEngine]:
    with seeded_schema(server, decimal_statements("trino")) as schema:
        yield SlayerQueryEngine(storage=_storage(str(tmp_path), server.datasource(schema), [big_dataset(data_source=DS)]))


async def test_decimals_are_exact(decimals_env: SlayerQueryEngine, server: Server) -> None:
    """Spec: queries/exact-decimals."""
    await check_decimal_scenarios(decimals_env, dialect=server.family.name)


# ---------------------------------------------------------------------------
# Per-statement timeout: query_max_run_time on the driver connection
# (spec: database/execution › the statement timeout as a session property)
# ---------------------------------------------------------------------------

# Runs for many seconds, bounded so a missing timeout fails rather than hangs.
SLOW_SQL = (
    "SELECT count(*) FROM UNNEST(sequence(1, 10000)) a(x) CROSS JOIN UNNEST(sequence(1, 10000)) b(y) "
    "CROSS JOIN UNNEST(sequence(1, 100)) c(z) WHERE x * y * z % 7 = 3"
)
TIMEOUT_ERROR = "EXCEEDED_TIME_LIMIT"
_SHOW_RUN_TIME = "SHOW SESSION LIKE 'query_max_run_time'"
_DURATION_UNITS = {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}


def seconds(text: str) -> float:
    match = re.fullmatch(r"\s*([\d.]+)\s*([a-z]+)\s*", text)
    assert match, text
    return float(match[1]) * _DURATION_UNITS[match[2]]


def _run_time_row(row: Any) -> dict[str, str]:
    """``SHOW SESSION`` row as ``{"value": ..., "default": ...}``."""
    items = row.items() if isinstance(row, dict) else zip(("name", "value", "default"), row)
    return {str(k).lower(): str(v) for k, v in items}


def pooled_run_time(client: SlayerSQLClient) -> dict[str, str]:
    with client._get_sync_engine_for_client().connect() as conn:
        return _run_time_row(tuple(conn.exec_driver_sql(_SHOW_RUN_TIME).one()))


def _spy_run_time(monkeypatch: pytest.MonkeyPatch, *, server: Server) -> list[Optional[str]]:
    """Record ``query_max_run_time`` on the driver connection right after the dialect sets it."""
    seen: list[Optional[str]] = []
    dialect_cls = type(server.dialect())
    real_set = dialect_cls.set_connection_timeout

    def spy(self, dbapi_connection: Any, timeout_seconds: int) -> object:
        prior = real_set(self, dbapi_connection, timeout_seconds)
        seen.append(server.family.session_property(dbapi_connection, "query_max_run_time"))
        return prior

    monkeypatch.setattr(dialect_cls, "set_connection_timeout", spy)
    return seen


def _spy_sent_run_time(engine: sa.Engine, *, server: Server) -> list[Optional[str]]:
    """Record ``query_max_run_time`` on the driver connection as each statement on ``engine`` is sent."""
    sent: list[Optional[str]] = []

    def record(conn: sa.Connection, *_: Any) -> None:
        sent.append(server.family.session_property(conn.connection.dbapi_connection, "query_max_run_time"))

    event.listen(engine, "before_cursor_execute", record)
    return sent


def _set_session_count(server: Server) -> int:
    ((count,),) = server.run([
        "SELECT count(*) FROM system.runtime.queries WHERE upper(trim(query)) LIKE 'SET SESSION%'",
    ])
    return int(count)


def _one_probe(server: Server) -> Any:
    return render_type_probe(exp.select(exp.Literal.number(1).as_("x")), dialect=server.dialect())


@pytest.mark.timeout(240)
class StatementTimeoutChecks:
    async def test_session_property_in_force_during_query(self, server: Server) -> None:
        client = SlayerSQLClient(datasource=server.datasource("default"))
        row = _run_time_row((await client.execute(sql=_SHOW_RUN_TIME, timeout_seconds=120)).rows[0])
        assert seconds(row["value"]) == 120

    async def test_timeout_stops_long_query(self, server: Server) -> None:
        client = SlayerSQLClient(datasource=server.datasource("default"))
        started = time.monotonic()
        with pytest.raises(Exception, match=TIMEOUT_ERROR):
            await client.execute(sql=SLOW_SQL, timeout_seconds=1)
        assert time.monotonic() - started < 30

    def test_timeout_stops_long_query_sync(self, server: Server) -> None:
        client = SlayerSQLClient(datasource=server.datasource("default"))
        started = time.monotonic()
        with pytest.raises(Exception, match=TIMEOUT_ERROR):
            client.execute_sync(SLOW_SQL, timeout_seconds=1)
        assert time.monotonic() - started < 30

    def test_setting_restored_on_pooled_connection(self, server: Server) -> None:
        client = SlayerSQLClient(datasource=server.datasource("default"))
        prior = pooled_run_time(client)
        assert prior["value"] == prior["default"]
        client.execute_sync("SELECT 1", timeout_seconds=1)
        assert pooled_run_time(client) == prior

    def test_setting_restored_after_timed_query_raised(self, server: Server) -> None:
        client = SlayerSQLClient(datasource=server.datasource("default"))
        prior = pooled_run_time(client)
        with pytest.raises(Exception, match=TIMEOUT_ERROR):
            client.execute_sync(SLOW_SQL, timeout_seconds=1)
        assert pooled_run_time(client) == prior

    async def test_no_set_session_sent(self, server: Server) -> None:
        client = SlayerSQLClient(datasource=server.datasource("default"))
        before = _set_session_count(server)
        await client.execute(sql="SELECT 1", timeout_seconds=30)
        client.execute_sync("SELECT 2", timeout_seconds=30)
        assert _set_session_count(server) == before

    async def test_type_probe_is_timed(self, server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
        seen = _spy_run_time(monkeypatch, server=server)
        client = SlayerSQLClient(datasource=server.datasource("default"))
        prior = pooled_run_time(client)
        sent = _spy_sent_run_time(client._get_sync_engine_for_client(), server=server)
        types = await client.get_result_column_types(_one_probe(server))
        assert {name: t.type for name, t in types.items()} == {"x": DataType.INTEGER}
        assert seen == ["60s"]
        assert set(sent) == {"60s"}
        assert pooled_run_time(client) == prior

    def test_sync_type_probe_is_timed(self, server: Server, monkeypatch: pytest.MonkeyPatch) -> None:
        seen = _spy_run_time(monkeypatch, server=server)
        client = SlayerSQLClient(datasource=server.datasource("default"))
        prior = pooled_run_time(client)
        engine = client._get_sync_engine_for_client()
        sent = _spy_sent_run_time(engine, server=server)
        types = get_result_column_types_sync(
            _one_probe(server), engine=engine, db_type=server.family.name, datasource_name=DS,
        )
        assert {name: t.type for name, t in types.items()} == {"x": DataType.INTEGER}
        assert seen == ["60s"]
        assert set(sent) == {"60s"}
        assert pooled_run_time(client) == prior


# ---------------------------------------------------------------------------
# Mode-B date functions (the shared oracle matrix + spec scenarios)
# ---------------------------------------------------------------------------

_DATE_CASES = matrix_cases()
assert len(_DATE_CASES) == 118


@pytest.fixture(scope="module")
def dates_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    seed = server_seed_statements(server.family.name, today=datetime.now(timezone.utc).date())
    with seeded_schema(server, seed) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_dates")), server.datasource(schema),
                       all_datasets(data_source=DS))


@pytest.fixture
def dates(dates_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=dates_storage)


async def _order_value(engine: SlayerQueryEngine, expr: str, *, order_id: int) -> Any:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.id", {"field": expr, "alias": "v"}],
    }))
    return {int(r["orders.id"]): r["v"] for r in resp.data}[order_id]


class DateFunctionsChecks:
    @pytest.mark.parametrize("case", _DATE_CASES, ids=[c.case_id for c in _DATE_CASES])
    async def test_matrix(self, dates: SlayerQueryEngine, case: DateCase) -> None:
        assert_case((await dates.execute(matrix_query(case))).data, case)

    async def test_scenarios(self, dates: SlayerQueryEngine) -> None:
        await check_server_scenarios(dates)

    @pytest.mark.parametrize("count,unit,expected", [
        (2, "hour", datetime(2024, 3, 1, 2, 0)),
        (-90, "minute", datetime(2024, 2, 29, 22, 30)),
        (30, "second", datetime(2024, 3, 1, 0, 0, 30)),
    ])
    async def test_sub_day_offset_of_a_date(
        self, dates: SlayerQueryEngine, count: int, unit: str, expected: datetime,
    ) -> None:
        expr = f"date_add(orders.order_date, {count}, '{unit}')"
        assert_value(await _order_value(dates, expr, order_id=1), expected, where=expr)

    async def test_iso_calendar_parts(self, dates: SlayerQueryEngine) -> None:
        """Order 4 is 2024-12-30, a Monday in ISO week 1 of 2025."""
        assert await _order_value(dates, "date_part('iso_year', orders.order_date)", order_id=4) == 2025
        assert await _order_value(dates, "date_part('day_of_week', orders.order_date)", order_id=4) == 1

    async def test_hourly_time_dimension_keeps_the_hour(self, dates: SlayerQueryEngine) -> None:
        resp = await dates.execute(SlayerQuery.model_validate({
            "population": "dt", "dimensions": ["dt.id"],
            "time_dimensions": [{"field": "dt.t1", "granularity": "hour"}],
        }))
        buckets = {int(r["dt.id"]): r["dt.t1"] for r in resp.data}
        assert str(buckets[1])[:19] == "2024-01-31 23:00:00"
        assert str(buckets[4])[:19] == "2024-06-02 10:00:00"


class TruncationChecks:
    """ROUND and ABS overflow at an integer's limits; ROUND takes INTEGER digits only."""

    @pytest.mark.parametrize(("expr", "expected"), [
        ("trunc(2147483647, -1)", 2147483640), ("trunc(-27, -1)", -20), ("trunc(orders.id * 1000 + 7, -1)", 1000),
        ("trunc(2.789, CAST(orders.id AS BIGINT))", 2.7), ("round(2.789, CAST(orders.id AS BIGINT))", 2.8),
        ("trunc(2, CAST(2147483648 AS BIGINT))", 2), ("round(2.5, CAST(-2147483649 AS BIGINT))", 0),
        ("trunc(2.5, 2147483648)", 2.5), ("trunc(2.5, 50)", 2.5), ("trunc(2.5, -50)", 0),
        ("trunc(2.5, -38)", 0), ("trunc(2.5, 38)", 2.5),
    ])
    async def test_value(self, dates: SlayerQueryEngine, expr: str, expected: float) -> None:
        assert await _order_value(dates, expr, order_id=1) == pytest.approx(expected)


# ---------------------------------------------------------------------------
# Time spine and custom granularities
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spine_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, server_statements(server.family.name)) as schema:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("pf_spine")))
        base = server.datasource(schema)
        for name, models in (("tr", server_datasets(data_source="tr")), ("tr_ts", server_datasets_ts(data_source="tr_ts"))):
            run_sync(storage.save_datasource(with_granularities(base, name=name)))
            for model in models:
                run_sync(storage.save_dataset(model))
        yield storage


class TimeSpineChecks:
    async def test_scenarios(self, spine_storage) -> None:
        await check_all(SlayerQueryEngine(storage=spine_storage), data_source="tr", ts_data_source="tr_ts")

    @pytest.mark.parametrize("size", [1, 10_000, 25_001])
    def test_integer_sequence_spans_the_sequence_cap(self, server: Server, size: int) -> None:
        sequence = server.dialect().build_integer_sequence(size=size).sql(dialect=server.dialect().sqlglot_name)
        rows = server.run([f"SELECT count(*), count(DISTINCT i), min(i), max(i) FROM ({sequence}) AS s"])
        assert rows == [[size, size, 0, size - 1]]

    @pytest.mark.parametrize("size", [101, 1_000, 1_234])
    def test_integer_sequence_digits_cover_the_range(self, server: Server, monkeypatch: pytest.MonkeyPatch, size: int) -> None:
        monkeypatch.setattr(trino_dialect_module, "_SEQUENCE_MAX", 10)  # 3+ digit factors at small sizes
        self.test_integer_sequence_spans_the_sequence_cap(server, size)


# ---------------------------------------------------------------------------
# One logical bucket type; a DATE meeting a TIMESTAMP reads as midnight
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def logical_types_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, logical_type_statements(server.family.name)) as schema:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("pf_logical_types")))
        run_sync(storage.save_datasource(logical_type_granularities(server.datasource(schema), name="tr_lt")))
        for model in logical_type_datasets(data_source="tr_lt"):
            run_sync(storage.save_dataset(model))
        yield storage


class LogicalTypesChecks:
    async def test_bucket_matrix(self, logical_types_storage, server: Server) -> None:
        await check_bucket_matrix(SlayerQueryEngine(storage=logical_types_storage), backend=server.family.name,
                                  data_source="tr_lt")

    async def test_mixed_date_timestamp(self, logical_types_storage, server: Server) -> None:
        await check_mixed(SlayerQueryEngine(storage=logical_types_storage), backend=server.family.name,
                          data_source="tr_lt")


def every_alias_failure_is_quoted(server: Server) -> None:
    with seeded_schema(server, ["CREATE TABLE kw_probe (a INTEGER)"]) as schema:
        with disposable_engine(server.family.url(server, schema=schema), **server.family.engine_kwargs) as engine:
            assert unquoted_alias_failures(
                dialect=server.dialect().sqlglot_name, words=keyword_universe(), table="kw_probe", column="a",
                fails=sa_statement_fails(engine), workers=8,
            ) == []


# ---------------------------------------------------------------------------
# Portable Mode-B library (spec: queries/scalar-functions, regex, json, mixed-type-coercion, string-matching)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def dev2120_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, dev2120_table_statements(LIB, dialect=server.family.name)) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_dev2120")), server.datasource(schema),
                       [lib_dataset(data_source=DS)])


class PortableLibraryChecks:
    async def test_library(self, dev2120_storage) -> None:
        await check_library(SlayerQueryEngine(storage=dev2120_storage))


# ---------------------------------------------------------------------------
# Window functions (spec: queries/window-functions › Every database runs the required windows or refuses
# with a typed error)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def windows_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, window_statements(server.family.name)) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_windows")), server.datasource(schema),
                       window_datasets(data_source=DS))


@pytest.fixture
def windows(windows_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=windows_storage)


class WindowsChecks:
    @pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
    async def test_the_matrix(self, windows: SlayerQueryEngine, case: WindowCase) -> None:
        await check_case(windows, case)


# ---------------------------------------------------------------------------
# Conditioned relationships (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › The
# boundary instant)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def conditioned_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, conditioned_statements(server.family.name)) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_conditioned")), server.datasource(schema),
                       conditioned_datasets(data_source=DS))


class ConditionedRelationshipsChecks:
    async def test_tier_at_sale_tier_now_and_as_of(self, conditioned_storage) -> None:
        await check_tiers(SlayerQueryEngine(storage=conditioned_storage))

    async def test_a_joined_alias_hop_into_a_query_backed_dataset(self, conditioned_storage) -> None:
        await check_query_backed_hop(SlayerQueryEngine(storage=conditioned_storage))

    async def test_the_boundary_instant_joins_no_version(self, conditioned_storage) -> None:
        await check_boundary(SlayerQueryEngine(storage=conditioned_storage))

    async def test_the_level_in_effect_at_a_step(self, conditioned_storage) -> None:
        await check_points(SlayerQueryEngine(storage=conditioned_storage))


# ---------------------------------------------------------------------------
# List fields (spec: models/list-columns, queries/list-functions, queries/list-children, aggregations/collect)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def lists(server: Server, tmp_path_factory) -> Iterator[tuple[YAMLStorage, DatasourceConfig]]:
    name = server.family.name
    statements = [*contractors_statements(dialect=name), *assignments_statements(dialect=name),
                  *mixed_numbers_statements(dialect=name)]
    with seeded_schema(server, statements) as schema:
        ds = server.datasource(schema)
        yield _storage(str(tmp_path_factory.mktemp("pf_lists")), ds,
                       [contractors_dataset(data_source=DS), assignments_dataset(data_source=DS),
                        mixed_numbers_dataset(data_source=DS)]), ds


class ListsChecks:
    async def test_lists(self, lists, server: Server) -> None:
        await check_lists(SlayerQueryEngine(storage=lists[0]), dialect=server.family.name)

    async def test_mixed_numeric_lists(self, lists) -> None:
        await check_mixed_numbers(SlayerQueryEngine(storage=lists[0]))

    def test_list_columns_ingested(self, lists) -> None:
        model = _ingested(lists[1], "contractors")
        typed = {c.name: (c.datatype, c.element_type) for c in model.fields if c.name in ("skills", "scores")}
        assert typed == {"skills": (DataType.ARRAY, DataType.STRING), "scores": (DataType.ARRAY, DataType.INTEGER)}


@pytest.fixture(scope="module")
def array_agg_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, array_agg_statements(dialect="trino")) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_array_agg")), server.datasource(schema),
                       [array_agg_orders(data_source=DS)])


async def test_array_agg_same_value(array_agg_storage) -> None:
    """Spec: Same value on every supporting database."""
    await check_array_agg(SlayerQueryEngine(storage=array_agg_storage))


# ---------------------------------------------------------------------------
# Result cells are their logical values (spec: database/execution › Presto result cells)
# ---------------------------------------------------------------------------

_CELLS_SQL = (
    "SELECT DATE '2024-01-02' AS d, TIMESTAMP '2024-01-02 10:30:00.123' AS ts, "
    "TIMESTAMP '2024-01-02 10:30:00.123 UTC' AS tz, TIME '10:30:00.123' AS t, "
    "ARRAY['Oslo', 'Rome'] AS cities, ARRAY[DECIMAL '1.50', DECIMAL '2.25'] AS prices, "
    "ARRAY[ARRAY[1, 2], ARRAY[3]] AS nested, ARRAY[1, NULL, 3] AS holes, "
    "CAST(NULL AS DATE) AS nd, CAST(NULL AS ARRAY(BIGINT)) AS na"
)


class ResultCellsChecks:
    async def test_temporal_and_list_cells_are_typed(self, server: Server) -> None:
        client = SlayerSQLClient(datasource=server.datasource("default"))
        try:
            [row] = (await client.execute(sql=_CELLS_SQL)).rows
        finally:
            await client.aclose()
            client.close()
        assert type(row["d"]) is date, row
        assert row["d"] == date(2024, 1, 2), row
        assert isinstance(row["ts"], datetime), row
        assert row["ts"].tzinfo is None, row
        assert row["ts"] == datetime(2024, 1, 2, 10, 30, 0, 123000), row
        assert isinstance(row["tz"], datetime), row
        assert row["tz"].utcoffset() == timedelta(0), row
        assert row["tz"].replace(tzinfo=None) == datetime(2024, 1, 2, 10, 30, 0, 123000), row
        assert row["t"] == time_of_day(10, 30, 0, 123000), row
        assert row["cities"] == ["Oslo", "Rome"], row
        assert row["prices"] == [Decimal("1.50"), Decimal("2.25")], row
        assert all(isinstance(p, Decimal) for p in row["prices"]), row
        assert row["nested"] == [[1, 2], [3]], row
        assert row["holes"] == [1, None, 3], row
        assert row["nd"] is None, row
        assert row["na"] is None, row


# ---------------------------------------------------------------------------
# A warm statement costs one request, and returns promptly
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", PATHS)
def test_warm_statement_costs_one_request(server: Server, base_storage, path: str) -> None:
    ((since,),) = server.run(["SELECT to_iso8601(current_timestamp)"])
    run_three(
        SlayerSQLClient(datasource=server.datasource(base_storage[1])), path=path,
        sql=lambda marker: f"SELECT '{marker}' AS m",
    )
    started = server.run([
        "SELECT query FROM system.runtime.queries"
        f" WHERE created >= from_iso8601_timestamp('{since}') ORDER BY query_id",
    ])
    assert_one_request_each([query for (query,) in started])


def test_warm_statements_return_promptly(server: Server, base_storage) -> None:
    """Spec: database/execution › A warm statement returns promptly."""
    client = SlayerSQLClient(datasource=server.datasource(base_storage[1]))
    try:
        client.execute_sync("SELECT 1")
        took = []
        for _ in range(3):
            started = time.monotonic()
            client.execute_sync("SELECT 1")
            took.append(time.monotonic() - started)
    finally:
        client.close()
    assert max(took) < 0.5, took


# ---------------------------------------------------------------------------
# A schema whose name holds a dot (spec: database/client-contract, models/table-names)
# ---------------------------------------------------------------------------

_DOTTED = f'{DOTTED_CATALOG}."sales.v1"'
_DOTTED_DDL = [
    f"CREATE SCHEMA {_DOTTED}",
    f"CREATE TABLE {_DOTTED}.customers (id INTEGER, name VARCHAR)",
    f"CREATE TABLE {_DOTTED}.orders (id INTEGER, customer_id INTEGER, code VARCHAR, amount INTEGER)",
    f"INSERT INTO {_DOTTED}.customers VALUES (1, 'a'), (2, 'b')",
    f"INSERT INTO {_DOTTED}.orders VALUES (1, 1, 'x', 10), (2, 2, 'y', 20)",
    f"CREATE VIEW {_DOTTED}.orders_v AS SELECT * FROM {_DOTTED}.orders",
]
#: The empty memory catalog the dotted-schema suite ingests ``--all-schemas`` from.
DOTTED_CATALOG_PROPERTIES = {DOTTED_CATALOG: "connector.name=memory\n"}


@pytest.fixture(scope="module")
def dotted_ds(server: Server) -> Iterator[DatasourceConfig]:
    server.run(_DOTTED_DDL, catalog=DOTTED_CATALOG)
    try:
        yield server.datasource("default", catalog=DOTTED_CATALOG)
    finally:
        engine_factory.reset_cache()
        server.run([f"DROP VIEW {_DOTTED}.orders_v", f"DROP TABLE {_DOTTED}.orders",
                    f"DROP TABLE {_DOTTED}.customers", f"DROP SCHEMA {_DOTTED}"], catalog=DOTTED_CATALOG)


class FamilyDottedSchemaChecks(DottedSchemaChecks):
    seed: ClassVar[Seed] = Seed(keys=False, table_comment=False)

    @pytest.mark.parametrize("spelled_by", ["typed_fields", "connection_string"])
    async def test_its_catalog_qualified_spelling_ingests_it(
        self, server: Server, dotted_ds: DatasourceConfig, tmp_path: Path, spelled_by: str,
    ) -> None:
        """Spec: models/table-names › A catalog-qualified spelling on Presto (and on Trino)."""
        ds = dotted_ds if spelled_by == "typed_fields" else server.url_datasource(
            "default", catalog=DOTTED_CATALOG, name=dotted_ds.name)
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(ds)
        stdout = cli_ingest(ds, storage_dir=str(tmp_path), scope=["--schema", f'{DOTTED_CATALOG}."sales.v1"'])
        assert "warn" not in stdout.lower(), stdout
        assert "deprecat" not in stdout.lower(), stdout
        await check_answers_without_drift(storage, ds=ds, dataset=await dotted_orders(storage, ds=ds, seed=self.seed))


# ---------------------------------------------------------------------------
# Names compare after lower-casing (spec: models/table-names, models/schema-drift)
# ---------------------------------------------------------------------------


async def test_a_case_differing_spelling_is_the_same_table(server: Server) -> None:
    """Spec: models/schema-drift › A case-differing spelling on Trino; models/table-names › … on Presto."""
    with seeded_schema(server, ["CREATE TABLE orders (id INTEGER, amount INTEGER)"]) as schema:
        ds = server.datasource(schema)
        model = SlayerDataset(name="orders", source=ossie_spelling(f"{schema.capitalize()}.Orders", read=server.family.name),
                              data_source=ds.name, fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="amount", expression="amount", datatype=DataType.INTEGER),
        ])
        client = SlayerSQLClient(datasource=ds)
        try:
            entries = await validate_datasource(datasource=ds, datasets=[model], client=client)
            with engine_factory.get_engine(ds).connect() as conn:
                absent = client._absent(conn, TableLocation(name="Orders", schema_name=schema.capitalize()))
        finally:
            await client.aclose()
            client.close()
    assert entries == []
    assert not absent


def test_json_column_cells_are_the_servers_json_text(server: Server) -> None:
    with seeded_schema(server, []) as schema:
        check_json_cells(
            server.datasource(schema),
            "SELECT JSON '{\"a\":1}' AS o, JSON 'null' AS jn, CAST(NULL AS JSON) AS sn",
        )


# ---------------------------------------------------------------------------
# Zone conversion executed (spec: queries/time-zones › Executed on Trino and Presto)
# ---------------------------------------------------------------------------


def _zone_literal(value: Any, *, kind: str) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return repr(value)
    text = str(value)
    if kind == "TIMESTAMPTZ":
        return f"TIMESTAMP '{text.removesuffix('+00:00')} UTC'"
    if kind in ("TIMESTAMP", "DECLARED_TIMESTAMP"):
        return f"TIMESTAMP '{text}'"
    if kind == "DATE":
        return f"DATE '{text}'"
    return "'" + text.replace("'", "''") + "'"


def _zone_statements(family: Family, tables: Iterable[Table]) -> list[str]:
    types = {"INT": "INTEGER", "DOUBLE": "DOUBLE", "TEXT": "VARCHAR", "DATE": "DATE", "TIMESTAMP": family.timestamp,
             "TIMESTAMPTZ": family.timestamp_tz, "DECLARED_TIMESTAMP": family.timestamp}
    out: list[str] = []
    for t in tables:
        kinds = dict(t.columns)
        out.append(f"CREATE TABLE {t.name} ({', '.join(f'{c} {types[k]}' for c, k in t.columns)})")
        if t.rows:
            rows = ", ".join(
                "(" + ", ".join(_zone_literal(v, kind=kinds[c]) for (c, _), v in zip(t.columns, row)) + ")"
                for row in t.rows
            )
            out.append(f"INSERT INTO {t.name} VALUES {rows}")
    return out


@pytest.fixture(scope="module")
def zones_engine(server: Server, tmp_path_factory) -> Iterator[SlayerQueryEngine]:
    with seeded_schema(server, _zone_statements(server.family, zone_tables())) as schema:
        ds = server.datasource(schema, name=ZONES_DS).model_copy(update={"time_zone": "UTC"})
        yield SlayerQueryEngine(storage=_storage(str(tmp_path_factory.mktemp("pf_zones")), ds, zone_datasets()))


class TimeZoneChecks:
    @pytest.mark.parametrize("field", ["ordered_at", "paid_at"])
    async def test_local_day_bucket(self, zones_engine: SlayerQueryEngine, field: str) -> None:
        resp = await zones_engine.execute(q(
            time_zone=NY, metrics=[m("sum(orders.amount)", "s")],
            time_dimensions=[{"field": f"orders.{field}", "granularity": "day"}],
        ))
        got = {day(r[f"orders.{field}"]): float(r["s"]) for r in resp.data}
        assert got == {local(i, NY).date(): amount(i) for i in ZONE_ROWS}, resp.sql

    async def test_utc_timestamp_near_midnight_lands_in_the_local_day(self, zones_engine: SlayerQueryEngine) -> None:
        resp = await zones_engine.execute(q(time_zone=NY, dimensions=["orders.id"],
                                            filter=["orders.ordered_at in '2024-12-31'"]))
        assert {int(r["orders.id"]) for r in resp.data} == {1}, resp.sql

    async def test_skipped_and_repeated_local_times(self, zones_engine: SlayerQueryEngine) -> None:
        """The engine's own rule: each value is the instant one of New York's two offsets gives it."""
        resp = await zones_engine.execute(SlayerQuery.model_validate({
            "population": "dst", "time_zone": "UTC", "dimensions": ["dst.id", "dst.local_at"],
        }))
        got = {i: naive(v) for i, v in by_id(resp, "dst.local_at", id_key="dst.id").items()}
        assert set(got) == set(DST_NAIVE), (got, resp.sql)
        for i, text in DST_NAIVE.items():
            assert got[i] - naive(text) in (timedelta(hours=4), timedelta(hours=5)), (i, got, resp.sql)

    async def test_a_25_hour_local_day(self, zones_engine: SlayerQueryEngine) -> None:
        resp = await zones_engine.execute(SlayerQuery.model_validate({
            "population": "hourly", "time_zone": NY, "metrics": [m("count(hourly.*)", "n")],
            "time_dimensions": [{"field": "hourly.ts", "granularity": "day"}],
        }))
        got = {day(r["hourly.ts"]): int(r["n"]) for r in resp.data}
        expected = Counter(to_zone(HOURLY_START + timedelta(hours=h), NY).date() for h in range(HOURLY_COUNT))
        assert got == dict(expected), resp.sql
        assert got[naive("2024-11-03").date()] == 25


# ---------------------------------------------------------------------------
# Time of day and time points at the engine's precision (spec: queries/time-of-day, queries/time-points)
# ---------------------------------------------------------------------------


async def _one_row(engine: SlayerQueryEngine, *dimensions: str, **query: Any) -> dict[str, Any]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "dimensions": [{"field": d, "alias": f"v{i}"} for i, d in enumerate(dimensions)],
        "filters": ["orders.id == 1"], **query,
    }))
    [row] = resp.data
    return row


class TimeOfDayChecks:
    async def test_one_value_at_the_engines_precision(self, base_env: SlayerQueryEngine, server: Server) -> None:
        literal, value = server.family.time_literal
        row = await _one_row(base_env, f"TIME '{literal}'", "CAST('10:30:00' AS TIME)",
                             "date_part('hour', TIME '10:30:00')")
        assert (row["v0"], row["v1"], int(row["v2"])) == (value, time_of_day(10, 30), 10), row

    async def test_current_time_is_the_time_of_day_of_now(self, base_env: SlayerQueryEngine) -> None:
        row = await _one_row(base_env, "current_time()", "now()")
        clock, now = row["v0"], row["v1"]
        assert type(clock) is time_of_day, row
        assert clock.tzinfo is None, row
        apart = abs((datetime.combine(date.min, clock) - datetime.combine(date.min, naive(now).time())).total_seconds())
        assert min(apart, 86400 - apart) <= 1, row


class TimePointChecks:
    async def test_a_millisecond_time_point_runs(self, base_env: SlayerQueryEngine) -> None:
        resp = await base_env.execute(SlayerQuery.model_validate({
            "population": "instants", "dimensions": ["instants.id"],
            "filters": ["instants.created_at >= '2024-01-15 10:00:00.250'"],
        }))
        assert {int(r["instants.id"]) for r in resp.data} == {2, _RECENT}, resp.sql

    async def test_a_relative_filter_runs(self, base_env: SlayerQueryEngine, server: Server) -> None:
        resp = await base_env.execute(SlayerQuery.model_validate({
            "population": "instants", "dimensions": ["instants.id"],
            "filters": ["instants.created_at = 'last 7 days'"],
        }))
        assert {int(r["instants.id"]) for r in resp.data} == {_RECENT}, resp.sql
        assert all(len(f) <= server.family.fraction_digits for f in _FRACTION.findall(resp.sql or "")), resp.sql


class SubMillisecondRefusalChecks:
    """An engine holding milliseconds refuses a finer literal or time point at plan time, naming it and itself."""

    @pytest.mark.parametrize(("dimension", "named"), [
        ("TIME '10:30:00.123456'", "10:30:00.123456"),
        ("CAST('10:30:00.1234' AS TIME)", "10:30:00.1234"),
        ("TIMESTAMP '2024-01-15 10:00:00.123456'", "2024-01-15 10:00:00.123456"),
    ])
    @pytest.mark.parametrize("dry_run", [False, True], ids=["executed", "dry_run"])
    async def test_a_sub_millisecond_literal_is_refused(
        self, base_env: SlayerQueryEngine, server: Server, dimension: str, named: str, dry_run: bool,
    ) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "dimensions": [{"field": dimension, "alias": "v"}]})
        with pytest.raises(SlayerError, match=server.family.display) as refused:
            await base_env.execute(query, dry_run=dry_run)
        assert named in str(refused.value)

    @pytest.mark.parametrize("dry_run", [False, True], ids=["executed", "dry_run"])
    async def test_a_sub_millisecond_time_point_is_refused(
        self, base_env: SlayerQueryEngine, server: Server, dry_run: bool,
    ) -> None:
        query = SlayerQuery.model_validate({
            "population": "instants", "dimensions": ["instants.id"],
            "filters": ["instants.created_at >= '2024-01-15 10:00:00.000500'"],
        })
        with pytest.raises(SlayerError, match=server.family.display) as refused:
            await base_env.execute(query, dry_run=dry_run)
        assert "10:00:00.0005" in str(refused.value)


# ---------------------------------------------------------------------------
# Reflected nullability (spec: models/fk-ingestion; the memory connector holds no unique key)
# ---------------------------------------------------------------------------
@contextlib.contextmanager
def non_null_schema(server: Server, *, not_null: bool = True) -> Generator[DatasourceConfig]:
    """A schema holding ``nn_people``, ``email`` NOT NULL unless ``not_null`` is false."""
    email = "email VARCHAR NOT NULL" if not_null else "email VARCHAR"
    with seeded_schema(server, [f"CREATE TABLE nn_people (id INTEGER, {email}, phone VARCHAR)"]) as schema:
        yield server.datasource(schema)


@pytest.fixture(scope="module")
def non_null_ds(server: Server) -> Iterator[DatasourceConfig]:
    with non_null_schema(server) as ds:
        yield ds


class FamilyNonNullIngestionChecks(NonNullIngestionChecks):
    seed: ClassVar[NonNullSeed] = NonNullSeed(keys=False)

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def to_many_storage(server: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    with seeded_schema(server, to_many_statements(server.family.name)) as schema:
        yield _storage(str(tmp_path_factory.mktemp("pf_to_many")), server.datasource(schema),
                       to_many_datasets(data_source=DS))


class ToManyRestrictionsChecks:
    @pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
    async def test_a_restriction_across_a_to_many_relationship(self, to_many_storage, name: str) -> None:
        await run_scenario(SlayerQueryEngine(storage=to_many_storage), name)
