"""Live Trino suite: a ``trinodb/trino`` container, each module seeding its own ``memory`` schema.

The federation tests run a second Trino with live Postgres and MySQL catalogs.

The ``memory`` connector has no primary or foreign keys, so relationships are hand-declared.
Skipped when ``testcontainers[trino]`` or the Trino driver is missing, or Docker is unreachable.
"""

import contextlib
import json
import math
import re
import statistics
import time
import uuid
from collections.abc import Generator, Iterable
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import quote

import pytest
from sqlglot import exp

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, TimeGranularity
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.core.source_names import ossie_spelling
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.live_schema.schema_drift import validate_datasource
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient, get_result_column_types_sync, render_type_probe
from slayer.sql.dialects import TrinoDialect, dialect_for_ds_type
from slayer.sql.dialects import trino as trino_dialect_module
from slayer.storage.yaml_storage import YAMLStorage
from tests.integration._container_memory import TRINO_MEMORY
from tests.integration._json_cells import check_json_cells
from tests.integration._live_env import skip_unavailable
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
from tests._dev2120_fixtures import (
    LIB,
    check_library,
    contractors_dataset,
    contractors_statements,
    lib_dataset,
    server_table_statements as dev2120_table_statements,
)
from tests._dev2457_fixtures import server_statements as window_statements, window_datasets
from tests._dev2457_matrix import CASE_IDS as WINDOW_CASE_IDS, CASES as WINDOW_CASES, WindowCase, check_case
from tests._array_agg_fixtures import check_array_agg
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._array_agg_fixtures import orders_statements as array_agg_statements
from tests._cast_fixtures import check_author_casts, check_boolean_casts, check_try_cast_targets
from tests._dev2137_fixtures import assignments_dataset, assignments_statements, check_lists
from tests._engine_helpers import disposable_engine
from tests._dotted_schema import DottedSchemaChecks, Seed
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
from tests._dev2018_fixtures import (
    check_bucket_matrix,
    check_mixed,
    server_datasets as logical_type_datasets,
    server_statements as logical_type_statements,
    with_granularities as logical_type_granularities,
)
from tests.integration._one_request import PATHS, assert_one_request_each, run_three
from tests._exact_decimal_fixtures import big_dataset, check_decimal_scenarios, decimal_statements

pytest.importorskip("testcontainers.trino")
pytest.importorskip("trino.sqlalchemy")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.core.network import Network  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.mysql import MySqlContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.postgres import PostgresContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.trino import TrinoContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

_IMAGE = "trinodb/trino:483"
_CATALOG = "memory"
_DOTTED_CATALOG = "dotted"
_DS = "testtrino"
_AMOUNTS = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
_CUSTOMER_IDS = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]

_ONE_PROBE = render_type_probe(exp.select(exp.Literal.number(1).as_("x")), dialect=TrinoDialect())


# ---------------------------------------------------------------------------
# Container, schemas, datasources
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session", autouse=True)
def _docker_available_or_skip():
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        skip_unavailable(f"Docker not available: {exc}")


@pytest.fixture(scope="session")
def trino_container(tmp_path_factory):
    # An empty second memory catalog for the dotted-schema suite, which ingests ``--all-schemas``.
    dotted = tmp_path_factory.mktemp("trino_catalogs") / f"{_DOTTED_CATALOG}.properties"
    dotted.write_text("connector.name=memory\n")
    trino = TrinoContainer(_IMAGE, container_start_timeout=180, mem_limit=TRINO_MEMORY)
    trino.with_volume_mapping(str(dotted), f"/etc/trino/catalog/{_DOTTED_CATALOG}.properties")
    with trino as container:
        yield container


def _host_port(container) -> tuple[str, int]:
    return container.get_container_host_ip(), int(container.get_exposed_port(8080))


def _url(container, schema: str | None = None, *, catalog: str = _CATALOG) -> str:
    host, port = _host_port(container)
    path = f"{catalog}/{schema}" if schema else catalog
    return f"trino://{container.user}@{host}:{port}/{path}"


def _run(
    container, statements: Iterable[str], *, schema: str | None = None, catalog: str = _CATALOG,
) -> list[list[Any]]:
    """Run ``statements`` in order on a raw driver cursor; the last one's rows."""
    rows: list[list[Any]] = []
    with disposable_engine(_url(container, schema, catalog=catalog)) as engine:
        raw = engine.raw_connection()
        try:
            cursor = raw.cursor()
            for statement in statements:
                cursor.execute(statement)
                rows = list(cursor.fetchall())
        finally:
            raw.close()
    return rows


def _drop_schema(container, schema: str) -> None:
    engine_factory.reset_cache()
    tables = _run(container, [f"SHOW TABLES FROM {_CATALOG}.{schema}"])
    _run(container, [
        *(f"DROP TABLE {_CATALOG}.{schema}.{table}" for (table,) in tables),
        f"DROP SCHEMA {_CATALOG}.{schema}",
    ])


@contextlib.contextmanager
def _seeded_schema(container, statements: Iterable[str]) -> Generator[str]:
    schema = f"test_{uuid.uuid4().hex[:12]}"
    _run(container, [f"CREATE SCHEMA {_CATALOG}.{schema}"])
    try:
        _run(container, statements, schema=schema)
        yield schema
    finally:
        _drop_schema(container, schema)


def _ds_config(container, schema: str, *, name: str = _DS, catalog: str = _CATALOG) -> DatasourceConfig:
    host, port = _host_port(container)
    return DatasourceConfig(
        name=name, type="trino", host=host, port=port,
        database=f"{catalog}/{schema}", username=container.user,
    )


def _storage(base_dir: str, datasource: DatasourceConfig, datasets: Iterable[SlayerDataset]) -> YAMLStorage:
    storage = YAMLStorage(base_dir=base_dir)
    run_sync(storage.save_datasource(datasource))
    for model in datasets:
        run_sync(storage.save_dataset(model))
    return storage


def _orders_rows(rows: Iterable[tuple[int, str, float, int, str]]) -> str:
    return ", ".join(
        f"({i}, '{status}', {amount}, {customer}, TIMESTAMP '{ts}', DATE '{ts[:10]}')"
        for i, status, amount, customer, ts in rows
    )


# ---------------------------------------------------------------------------
# Base orders / customers
# ---------------------------------------------------------------------------

_BASE_ORDERS = [
    (1, "completed", 100.0, 1, "2024-01-15 10:00:00"),
    (2, "completed", 200.0, 1, "2024-01-20 11:00:00"),
    (3, "pending", 50.0, 2, "2024-02-10 09:00:00"),
    (4, "completed", 150.0, 2, "2024-02-15 14:00:00"),
    (5, "cancelled", 75.0, 3, "2024-03-01 08:00:00"),
    (6, "pending", 300.0, 3, "2024-03-10 16:00:00"),
]
_PCT_AMOUNTS = [100.0, 200.0, 50.0, 150.0, 300.0, 25.0, 10.01]

_BASE_SEED = [
    "CREATE TABLE customers (id INTEGER, name VARCHAR, region VARCHAR)",
    "CREATE TABLE orders (id INTEGER, status VARCHAR, amount DOUBLE, customer_id INTEGER, "
    "created_at TIMESTAMP(6), created_on DATE)",
    "INSERT INTO customers VALUES (1, 'Acme Corp', 'US'), (2, 'Globex', 'EU'), (3, 'Initech', 'US')",
    f"INSERT INTO orders VALUES {_orders_rows(_BASE_ORDERS)}",
    "CREATE TABLE pct_amounts (id INTEGER, amount DOUBLE)",
    "INSERT INTO pct_amounts VALUES " + ", ".join(f"({i}, {a})" for i, a in enumerate(_PCT_AMOUNTS, start=1)),
    *seed_statements(
        timestamp_type="TIMESTAMP(6)", text_type="VARCHAR", float_type="DOUBLE", typed_temporals=True,
    ),
]


def _base_datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(
            name="orders", source="orders", data_source=_DS,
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
            name="customers", source="customers", data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="region", expression="region", datatype=DataType.STRING),
            ], primary_key=['id'],
        ),
        SlayerDataset(
            name="pct_amounts", source="pct_amounts", data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        ),
        streak_dataset(_DS),
    ]


@pytest.fixture(scope="module")
def _trino_base(trino_container, tmp_path_factory):
    with _seeded_schema(trino_container, _BASE_SEED) as schema:
        storage = _storage(
            str(tmp_path_factory.mktemp("trino_env")), _ds_config(trino_container, schema), _base_datasets(),
        )
        yield storage, schema


@pytest.fixture
def trino_env(_trino_base) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_trino_base[0])


@pytest.fixture
def trino_direct(trino_container, _trino_base):
    """Run raw SQL in the base schema."""
    return lambda sql: _run(trino_container, [sql], schema=_trino_base[1])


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


@pytest.mark.integration
class TestTrinoQueries:
    async def test_try_cast_integer_targets(self, trino_env: SlayerQueryEngine) -> None:
        await check_try_cast_targets(trino_env, dataset="orders")

    async def test_author_casts(self, trino_env: SlayerQueryEngine) -> None:
        await check_author_casts(trino_env, dataset="orders")
        await check_boolean_casts(trino_env, dataset="orders")

    async def test_count_all(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
        }))
        assert result.row_count == 1
        assert result.data[0]["orders._count"] == 6

    async def test_regex_literal_extension_column(self, trino_env: SlayerQueryEngine) -> None:
        """A ``(?:...)`` regex literal and a ``%`` LIKE pattern execute verbatim."""
        orders = await trino_env.storage.get_dataset("orders")
        assert orders is not None
        await trino_env.storage.save_dataset(orders.model_copy(update={"name": "orders_rx", "fields": [
            *orders.fields, DatasetField(name="rx", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="TRINO", expression="CASE WHEN status LIKE '%pend%' OR status = '(?i)(?:too complicated|too complex)' THEN 1 ELSE 0 END")]), datatype=DataType.FLOAT),
        ]}))
        query = SlayerQuery(
            population="orders_rx",
            dimensions=[QueryDimension(field="orders_rx.rx")],
            metrics=[QueryMetric(metric="count(orders_rx.*)")],
        )
        result = await trino_env.execute(query=query)
        assert {int(r["orders_rx.rx"]): r["orders_rx._count"] for r in result.data} == {1: 2, 0: 4}

    async def test_sum_measure(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "sum(orders.total)"}],
        }))
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(875.0)

    async def test_string_hygiene_functions_execute(self, trino_env: SlayerQueryEngine) -> None:
        for filt in ("lower(orders.status) = 'completed'", "substr(orders.status, 1, 4) = 'comp'"):
            result = await trino_env.execute(query=SlayerQuery.model_validate({
                "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": [filt],
            }))
            assert result.data[0]["orders._count"] == 3, result.sql

    async def test_trunc_truncates_toward_zero(self, trino_env: SlayerQueryEngine) -> None:
        for filt, expected in (("trunc(orders.total) >= 100", 4), ("trunc(orders.total / 40.0) == 2", 1)):
            result = await trino_env.execute(query=SlayerQuery.model_validate({
                "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": [filt],
            }))
            assert result.data[0]["orders._count"] == expected, result.sql

    async def test_avg_measure(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "avg(orders.avg_amount)"}],
        }))
        assert float(result.data[0]["orders.avg_amount_avg"]) == pytest.approx(875.0 / 6)

    async def test_group_by_status(self, trino_env: SlayerQueryEngine) -> None:
        assert await _count_by(trino_env, dimension="status") == {"completed": 3, "pending": 2, "cancelled": 1}

    async def test_filter_equals(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": ["orders.status == 'completed'"],
        }))
        assert result.data[0]["orders._count"] == 3

    async def test_filter_gt(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": ["orders.total > 100"],
        }))
        assert result.data[0]["orders._count"] == 3

    async def test_composite_filter(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.status == 'completed' or orders.status == 'pending'"],
        }))
        assert result.data[0]["orders._count"] == 5

    async def test_order_by_desc(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        }))
        assert result.data[0]["orders.status"] == "completed"

    async def test_limit(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"], "limit": 2,
        }))
        assert result.row_count == 2

    async def test_limit_offset(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "orders.status", "direction": "asc"}], "limit": 2, "offset": 1,
        }))
        assert [r["orders.status"] for r in result.data] == ["completed", "pending"]

    async def test_multiple_measures(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.total)"}],
            "dimensions": ["orders.status"],
        }))
        completed = next(r for r in result.data if r["orders.status"] == "completed")
        assert completed["orders._count"] == 3
        assert float(completed["orders.total_sum"]) == pytest.approx(450.0)

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_month_granularity(self, trino_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(trino_env, field=column, granularity="month") == {
            "2024-01-01": 2, "2024-02-01": 2, "2024-03-01": 2,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_granularity(self, trino_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(trino_env, field=column, granularity="week") == {
            "2024-01-15": 2, "2024-02-05": 1, "2024-02-12": 1, "2024-02-26": 1, "2024-03-04": 1,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_sunday_granularity(self, trino_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(trino_env, field=column, granularity="week_sunday") == {
            "2024-01-14": 2, "2024-02-04": 1, "2024-02-11": 1, "2024-02-25": 1, "2024-03-10": 1,
        }

    async def test_time_dimension_with_date_range(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_at", "granularity": "month",
                "date_range": ["2024-01-01", "2024-02-28"],
            }],
        }))
        assert sum(r["orders._count"] for r in result.data) == 4

    async def test_date_range_on_date_column(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_on", "granularity": "day",
                "date_range": ["2024-02-10", "2024-03-01"],
            }],
        }))
        assert sum(r["orders._count"] for r in result.data) == 3

    async def test_time_shift_with_date_range(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery(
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

    async def test_consecutive_periods_with_boolean_predicate(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery(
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
        self, trino_env: SlayerQueryEngine, column: str, granularity: str,
    ) -> None:
        await assert_calendar_streak(trino_env, field=column, granularity=granularity)

    async def test_change_with_date_range(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery(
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

    async def test_change_pct_with_date_range(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery(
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

    async def test_multiple_date_range_shifts(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery(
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


@pytest.mark.integration
class TestTrinoInvariants:
    async def test_sum_of_grouped_counts_equals_total(self, trino_env: SlayerQueryEngine) -> None:
        total = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
        }))
        grouped = await _count_by(trino_env, dimension="status")
        assert sum(grouped.values()) == total.data[0]["orders._count"] == 6

    async def test_adding_a_measure_keeps_rows(self, trino_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"],
                "metrics": [{"metric": f} for f in measures],
            })

        narrow = await trino_env.execute(query=query("count(orders.*)"))
        wide = await trino_env.execute(query=query("count(orders.*)", "sum(orders.total)", "median(orders.total)"))
        assert wide.row_count == narrow.row_count == 3
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {
            r["orders.status"]: r["orders._count"] for r in narrow.data
        }


# ---------------------------------------------------------------------------
# Median / percentile: Trino's APPROX_PERCENTILE
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestTrinoMedianPercentile:
    async def test_median_and_percentiles_are_exact(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [
                {"metric": "median(orders.total)", "alias": "p50"},
                {"metric": "percentile(orders.total, p=0.9)", "alias": "p90"},
                {"metric": "percentile(orders.total, p=0.25)", "alias": "p25"},
            ],
        }))
        row = result.data[0]
        assert (float(row["p50"]), float(row["p90"]), float(row["p25"])) == pytest.approx((125.0, 250.0, 81.25))

    async def test_grouped_median_is_exact(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "median(orders.total)", "alias": "p50"}],
        }))
        by_status = {r["orders.status"]: float(r["p50"]) for r in result.data}
        assert by_status == pytest.approx({"completed": 150, "pending": 175, "cancelled": 75})

    async def test_p90_is_interpolated(self, trino_env: SlayerQueryEngine) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "pct_amounts", "metrics": [{"metric": "percentile(pct_amounts.amount, p=0.9)", "alias": "p90"}],
        }))
        assert float(result.data[0]["p90"]) == pytest.approx(240.0)

    async def test_emits_no_approx_percentile(self, trino_env: SlayerQueryEngine) -> None:
        dry = await trino_env.execute(
            query=SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "median(orders.total)"}],
            }), dry_run=True,
        )
        assert dry.sql is not None
        assert "APPROX_PERCENTILE" not in dry.sql.upper()


@pytest.fixture(scope="module")
def _trino_dev2458(trino_container, tmp_path_factory):
    with _seeded_schema(trino_container, dev2458.statements(dialect="trino")) as schema:
        ds = _ds_config(trino_container, schema)
        yield _storage(str(tmp_path_factory.mktemp("trino_dev2458")), ds, dev2458.datasets(data_source=_DS))


@pytest.mark.integration
class TestTrinoDistinctAndPercentiles:
    """Spec: aggregations/distinct-and-percentiles — the ordered-set split's discrete pick and native approx_percentile."""

    @pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_types], ids=lambda c: c.__name__)
    async def test_matrix(self, _trino_dev2458, check) -> None:
        await dev2458.run_check(check, storage=_trino_dev2458)


# ---------------------------------------------------------------------------
# Native statistics and approximate distinct
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestTrinoStatAggregations:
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
    async def test_native_statistic(self, trino_env: SlayerQueryEngine, formula: str, expected: float) -> None:
        result = await trino_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": formula, "alias": "v"}],
        }))
        assert float(result.data[0]["v"]) == pytest.approx(expected, rel=1e-6)

    async def test_approx_distinct(self, trino_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count_distinct_approx(orders.customer_id)", "alias": "v"}],
        })
        result = await trino_env.execute(query=query)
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
def trino_cross_dataset_env(trino_container, tmp_path):
    seed = [
        "CREATE TABLE customers (id INTEGER, name VARCHAR, region VARCHAR, score DOUBLE)",
        "CREATE TABLE orders (id INTEGER, status VARCHAR, amount DOUBLE, customer_id INTEGER, "
        "created_at TIMESTAMP(6), created_on DATE)",
        "INSERT INTO customers VALUES (1, 'Alice', 'US', 90.0), (2, 'Bob', 'EU', 60.0), (3, 'Charlie', 'US', 80.0)",
        f"INSERT INTO orders VALUES {_orders_rows(_CROSS_ORDERS)}",
    ]
    with _seeded_schema(trino_container, seed) as schema:
        storage = _storage(str(tmp_path), _ds_config(trino_container, schema), [
            SlayerDataset(
                name="orders", source="orders", data_source=_DS, default_time_dimension="created_at",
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
                name="customers", source="customers", data_source=_DS,
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="name", expression="name", datatype=DataType.STRING),
                    DatasetField(name="region", expression="region", datatype=DataType.STRING),
                    DatasetField(name="avg_score", expression="score", datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
        ])
        yield SlayerQueryEngine(storage=storage)


@pytest.mark.integration
class TestCrossModelAndMultistageTrino:
    async def test_cross_model_measure(self, trino_cross_dataset_env: SlayerQueryEngine) -> None:
        result = await trino_cross_dataset_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="avg(customers.avg_score)")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 3
        assert [float(r["customers.avg_score_avg"]) for r in result.data] == pytest.approx([90.0, 60.0, 85.0])

    async def test_query_list_named(self, trino_cross_dataset_env: SlayerQueryEngine) -> None:
        inner = SlayerQuery(
            name="monthly", population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        outer = SlayerQuery(population="monthly", metrics=[QueryMetric(metric="count(monthly.*)")])
        result = await trino_cross_dataset_env.execute(query=[inner, outer])
        assert result.data[0]["monthly._count"] == 3

    async def test_create_model_from_query(self, trino_cross_dataset_env: SlayerQueryEngine) -> None:
        source = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        saved = await trino_cross_dataset_env.create_dataset_from_query(query=source, name="trino_monthly")
        assert saved.source_queries is not None
        result = await trino_cross_dataset_env.execute(
            query=SlayerQuery(population="trino_monthly", metrics=[QueryMetric(metric="count(trino_monthly.*)")])
        )
        assert result.data[0]["trino_monthly._count"] == 3

    async def test_sql_dimension(self, trino_cross_dataset_env: SlayerQueryEngine) -> None:
        result = await trino_cross_dataset_env.execute(query=SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="CASE WHEN orders.amount > 100 THEN 'high' ELSE 'low' END", alias="tier")],
            metrics=[QueryMetric(metric="count(orders.*)")],
        ))
        assert {r["tier"]: r["orders._count"] for r in result.data} == {"high": 3, "low": 3}

    async def test_grouped_counts_across_join_sum_to_total(self, trino_cross_dataset_env: SlayerQueryEngine) -> None:
        result = await trino_cross_dataset_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        assert {r["customers.region"]: int(r["n"]) for r in result.data} == {"US": 4, "EU": 2}

    async def test_joined_measure_keeps_rows(self, trino_cross_dataset_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"],
                "metrics": [{"metric": f} for f in measures],
            })

        narrow = await trino_cross_dataset_env.execute(query=query("count(*)"))
        wide = await trino_cross_dataset_env.execute(query=query("count(*)", "avg(customers.avg_score)"))
        assert wide.row_count == narrow.row_count == 2
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {"completed": 4, "pending": 2}


# ---------------------------------------------------------------------------
# Federation: one Trino datasource joining Postgres and MySQL catalogs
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
    + ", ".join(f"({i}, '{status}', {amount}, {customer})" for i, status, amount, customer, _ in _BASE_ORDERS),
]


@pytest.fixture(scope="module")
def trino_federation_env(tmp_path_factory):
    """A Trino whose ``postgresql`` / ``mysql`` catalogs are live containers, as one SLayer datasource."""
    catalog_dir = tmp_path_factory.mktemp("trino_catalogs")
    trino = TrinoContainer(_IMAGE, container_start_timeout=180, mem_limit=TRINO_MEMORY)
    for name, properties in _FED_CATALOGS.items():
        path = catalog_dir / f"{name}.properties"
        path.write_text(properties)
        trino.with_volume_mapping(str(path), f"/etc/trino/catalog/{name}.properties")
    with Network() as network:
        postgres = PostgresContainer(
            "postgres:16-alpine", username="slayer", dbname="fed",
            password="slayer",  # NOSONAR(S2068) — testcontainer credentials, not real secrets
        ).with_network(network).with_network_aliases("pg")
        mysql = MySqlContainer(
            "mysql:8.0", dbname="shop",
            root_password="root",  # NOSONAR(S2068) — testcontainer credentials, not real secrets
        ).with_network(network).with_network_aliases("mysql")
        with postgres, mysql, trino.with_network(network):
            _run(trino, _FED_SEED, catalog="postgresql")
            yield SlayerQueryEngine(storage=_storage(
                str(tmp_path_factory.mktemp("trino_fed")),
                _ds_config(trino, "public", name="fed", catalog="postgresql"),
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


@pytest.mark.integration
class TestTrinoFederation:
    async def test_join_across_catalogs(self, trino_federation_env: SlayerQueryEngine) -> None:
        result = await trino_federation_env.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}, {"metric": "sum(orders.amount)", "alias": "revenue"}],
        }))
        assert {
            r["customers.region"]: (int(r["n"]), float(r["revenue"])) for r in result.data
        } == {"US": (4, 675.0), "EU": (2, 200.0)}

    async def test_grouped_counts_sum_to_total(self, trino_federation_env: SlayerQueryEngine) -> None:
        grouped = await trino_federation_env.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region", "orders.status"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        total = await trino_federation_env.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        assert sum(int(r["n"]) for r in grouped.data) == int(total.data[0]["n"]) == len(_BASE_ORDERS)


@pytest.fixture
def trino_derived_chain_env(trino_container, tmp_path):
    seed = [
        "CREATE TABLE b_tbl (id INTEGER, foo_raw DOUBLE)",
        "CREATE TABLE a_tbl (id INTEGER, bar DOUBLE, b_id INTEGER, raw_a DOUBLE)",
        "INSERT INTO b_tbl VALUES (1, 200.0), (2, 50.0)",
        "INSERT INTO a_tbl VALUES (10, 4.0, 1, 100.0), (11, 1.0, 2, 5.0)",
    ]
    with _seeded_schema(trino_container, seed) as schema:
        storage = _storage(str(tmp_path), _ds_config(trino_container, schema), [
            SlayerDataset(
                name="b_tbl", data_source=_DS, source="b_tbl",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="foo_raw", expression="foo_raw", datatype=DataType.FLOAT),
                    DatasetField(name="foo_normalized", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="TRINO", expression="foo_raw / 100.0")]), datatype=DataType.FLOAT),
                ], primary_key=['id'],
            ),
            SlayerDataset(
                name="a_tbl", data_source=_DS, source="a_tbl",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="bar", expression="bar", datatype=DataType.FLOAT),
                    DatasetField(name="b_id", expression="b_id", datatype=DataType.INTEGER),
                    DatasetField(name="raw_a", expression="raw_a", datatype=DataType.FLOAT),
                    DatasetField(name="ratio_using_derived", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="TRINO", expression="a_tbl.bar / b_tbl.foo_normalized")]), datatype=DataType.FLOAT),
                ], primary_key=['id'],
                relationships=[DatasetRelationship(to="b_tbl", from_columns=["b_id"], to_columns=["id"])],
            ),
        ])
        yield SlayerQueryEngine(storage=storage)


@pytest.mark.integration
async def test_cross_model_derived_columnsql(trino_derived_chain_env: SlayerQueryEngine) -> None:
    response = await trino_derived_chain_env.execute(SlayerQuery(
        population="a_tbl",
        dimensions=[QueryDimension(field="a_tbl.id"), QueryDimension(field="a_tbl.ratio_using_derived")],
        order=[OrderItem(field="a_tbl.id", direction="asc")],
    ))
    assert [float(r["a_tbl.ratio_using_derived"]) for r in response.data] == [pytest.approx(2.0)] * 2


# ---------------------------------------------------------------------------
# epoch
# ---------------------------------------------------------------------------


@pytest.fixture
def trino_epoch_env(trino_container, tmp_path):
    seed = ["CREATE TABLE ep (id INTEGER, ts TIMESTAMP(6), d DATE)",
            "INSERT INTO ep VALUES (1, TIMESTAMP '1970-01-01 00:00:00.999999', DATE '1970-01-02'), "
            "(2, TIMESTAMP '2024-01-01 00:00:01.500000', DATE '1969-12-31')"]
    with _seeded_schema(trino_container, seed) as schema:
        storage = _storage(str(tmp_path), _ds_config(trino_container, schema), [SlayerDataset(
            name="ep", source="ep", data_source=_DS, fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="ts", expression="ts", datatype=DataType.DATETIME),
                DatasetField(name="d", expression="d", datatype=DataType.DATE)], primary_key=['id'],
        )])
        yield SlayerQueryEngine(storage=storage)


@pytest.mark.integration
async def test_epoch_keeps_microseconds(trino_epoch_env: SlayerQueryEngine) -> None:
    """``date_diff`` stops at milliseconds; a ``TIMESTAMP(6)``'s epoch keeps all six digits."""
    resp = await trino_epoch_env.execute(SlayerQuery.model_validate({
        "population": "ep", "distinct_dimension_values": False,
        "dimensions": ["ep.id", {"field": "date_part('epoch', ep.ts)", "alias": "t"},
                       {"field": "date_part('epoch', ep.d)", "alias": "d"}],
    }))
    got = {int(r["ep.id"]): (float(r["t"]), float(r["d"])) for r in resp.data}
    assert got == {1: (0.999999, 86400.0), 2: (1704067201.5, -86400.0)}, resp.sql


# ---------------------------------------------------------------------------
# log10 / log2, windowed-field filter
# ---------------------------------------------------------------------------


@pytest.fixture
def trino_log_env(trino_container, tmp_path):
    seed = ["CREATE TABLE orders (id INTEGER, amount DOUBLE)", "INSERT INTO orders VALUES (1, 100.0), (2, 256.0), (3, 300.0)"]
    with _seeded_schema(trino_container, seed) as schema:
        storage = _storage(str(tmp_path), _ds_config(trino_container, schema), [SlayerDataset(
            name="orders", source="orders", data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                DatasetField(name="log_amount", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="TRINO", expression="log10(amount)")]), datatype=DataType.FLOAT),
                DatasetField(name="log2_amount", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="TRINO", expression="log2(amount)")]), datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )])
        yield SlayerQueryEngine(storage=storage)


@pytest.mark.integration
async def test_log10_log2_round_trip(trino_log_env: SlayerQueryEngine) -> None:
    query = SlayerQuery.model_validate({
        "population": "orders",
        "metrics": [{"metric": "max(orders.log_amount)", "alias": "l10"}, {"metric": "max(orders.log2_amount)", "alias": "l2"}],
    })
    result = await trino_log_env.execute(query)
    assert float(result.data[0]["l10"]) == pytest.approx(math.log10(300.0), rel=1e-9)
    assert float(result.data[0]["l2"]) == pytest.approx(math.log2(300.0), rel=1e-9)
    sql = (result.sql or "").lower().replace(" ", "")
    assert "log10(" in sql, result.sql
    assert "log2(" in sql, result.sql
    assert "log(10," not in sql, result.sql
    assert "log(2," not in sql, result.sql


@pytest.fixture
def trino_planets_env(trino_container, tmp_path):
    seed = [
        "CREATE TABLE planets (id INTEGER, name VARCHAR, mass DOUBLE)",
        "INSERT INTO planets VALUES (1, 'Mercury', 0.33), (2, 'Venus', 4.87), (3, 'Earth', 5.97), "
        "(4, 'Mars', 0.642), (5, 'Jupiter', 1898.0), (6, 'Saturn', 568.0)",
    ]
    with _seeded_schema(trino_container, seed) as schema:
        storage = _storage(str(tmp_path), _ds_config(trino_container, schema), [SlayerDataset(
            name="planets", source="planets", data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="mass", expression="mass", datatype=DataType.FLOAT),
                DatasetField(name="rn", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="TRINO", expression="row_number() over (order by mass desc)")]), datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )])
        yield SlayerQueryEngine(storage=storage)


@pytest.mark.integration
async def test_filter_on_windowed_column(trino_planets_env: SlayerQueryEngine) -> None:
    """A filter on a windowed field applies outside the materialised window."""
    query = SlayerQuery.model_validate({"population": "planets", "dimensions": ["planets.name"], "filters": ["planets.rn <= 3"]})
    result = await trino_planets_env.execute(query)
    assert {r["planets.name"] for r in result.data} == {"Jupiter", "Saturn", "Earth"}


# ---------------------------------------------------------------------------
# Mode-A {var} escaping: Trino string literals take '' doubling, backslash is literal
# ---------------------------------------------------------------------------

_ESC_ROWS = [(1, "a\\'b", 10.0), (2, "plain", 20.0), (3, 'say "hi"', 30.0), (4, "back\\slash", 40.0)]


@pytest.fixture(scope="module")
def _trino_esc_storage(trino_container, tmp_path_factory):
    seed = [
        "CREATE TABLE esc (id INTEGER, status VARCHAR, amount DOUBLE)",
        "INSERT INTO esc VALUES " + ", ".join(f"({i}, {sql_literal(s)}, {a})" for i, s, a in _ESC_ROWS),
    ]
    with _seeded_schema(trino_container, seed) as schema:
        yield _storage(str(tmp_path_factory.mktemp("trino_esc")), _ds_config(trino_container, schema), [SlayerDataset(
            name="esc", source="esc", data_source=_DS, filters=["status = '{v}'"],
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )])


@pytest.mark.integration
class TestTrinoModeAEscaping:
    @pytest.mark.parametrize("value,expected", [("a\\'b", 10.0), ('say "hi"', 30.0), ("back\\slash", 40.0)])
    async def test_value_matches_only_its_row(self, _trino_esc_storage, value: str, expected: float) -> None:
        resp = await SlayerQueryEngine(storage=_trino_esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "sum(esc.amount)"}], "variables": {"v": value},
        }))
        assert resp.row_count == 1
        assert float(resp.data[0]["esc.amount_sum"]) == expected

    async def test_breakout_attempt_matches_nothing(self, _trino_esc_storage) -> None:
        resp = await SlayerQueryEngine(storage=_trino_esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "count(esc.*)"}], "variables": {"v": "x' OR '1'='1"},
        }))
        assert int(resp.data[0]["esc._count"]) == 0


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------

_INGEST_SEED = [
    "CREATE TABLE customers (id INTEGER, name VARCHAR)",
    "CREATE TABLE orders (id INTEGER, customer_id BIGINT, quantity INTEGER, amount DOUBLE, "
    "price DECIMAL(10, 2), status VARCHAR, created_at TIMESTAMP(6), "
    "created_tz TIMESTAMP(6) WITH TIME ZONE, order_date DATE, is_paid BOOLEAN)",
    "COMMENT ON TABLE orders IS 'All orders'",
    "COMMENT ON COLUMN orders.amount IS 'Order amount'",
    "INSERT INTO customers VALUES (1, 'Acme')",
    "INSERT INTO orders VALUES (1, 1, 5, 100.0, 9.99, 'completed', TIMESTAMP '2024-01-01 10:00:00', "
    "TIMESTAMP '2024-01-01 10:00:00 UTC', DATE '2024-01-01', TRUE)",
]


@pytest.fixture(scope="module")
def trino_ingest_ds(trino_container):
    with _seeded_schema(trino_container, _INGEST_SEED) as schema:
        yield _ds_config(trino_container, schema)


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


@pytest.mark.integration
class TestTrinoIngestion:
    def test_column_types(self, trino_ingest_ds) -> None:
        columns = {c.name: c for c in _ingested(trino_ingest_ds, "orders").fields}
        assert {name: c.datatype for name, c in columns.items()} == {
            "id": DataType.INTEGER, "customer_id": DataType.INTEGER, "quantity": DataType.INTEGER,
            "amount": DataType.FLOAT, "price": DataType.DECIMAL, "status": DataType.STRING,
            "created_at": DataType.DATETIME, "created_tz": DataType.DATETIME_TZ,
            "order_date": DataType.DATE, "is_paid": DataType.BOOLEAN,
        }
        assert "DECIMAL" in (columns["price"].db_type or "").upper()

    def test_comments_imported(self, trino_ingest_ds) -> None:
        orders = _ingested(trino_ingest_ds, "orders")
        assert orders.description == "All orders"
        by_name = {c.name: c for c in orders.fields}
        assert by_name["amount"].description == "Order amount"
        assert by_name["status"].description is None
        assert _ingested(trino_ingest_ds, "customers").description is None

    def test_no_keys_or_joins_discovered(self, trino_ingest_ds) -> None:
        orders = _ingested(trino_ingest_ds, "orders")
        assert [c.name for c in orders.fields if c.name in orders.primary_key] == []
        assert orders.relationships == []

    async def test_reingest_is_idempotent(self, trino_ingest_ds, tmp_path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(trino_ingest_ds)
        engine = SlayerQueryEngine(storage=storage)
        client = engine.client_for(trino_ingest_ds)
        try:
            await ingest_datasource_idempotent(datasource=trino_ingest_ds, storage=storage, client=client)
            first = await _stored_dumps(storage, "orders", "customers")
            await ingest_datasource_idempotent(datasource=trino_ingest_ds, storage=storage, client=client)
            assert await _stored_dumps(storage, "orders", "customers") == first
        finally:
            await engine.aclose()
            engine.close()


# ---------------------------------------------------------------------------
# Decimal native-type preservation
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _trino_decimal_storage(trino_container, tmp_path_factory):
    seed = [
        "CREATE TABLE decimal_orders (id INTEGER, amount DECIMAL(18, 2), short_amount DECIMAL(16, 4))",
        "INSERT INTO decimal_orders VALUES (1, DECIMAL '90071992547409.91', DECIMAL '900719925474.0992'), "
        "(2, DECIMAL '0.02', DECIMAL '0.0001')",
    ]
    with _seeded_schema(trino_container, seed) as schema:
        datasource = _ds_config(trino_container, schema)
        yield _storage(
            str(tmp_path_factory.mktemp("trino_decimal")), datasource, [_ingested(datasource, "decimal_orders")],
        )


@pytest.mark.integration
@pytest.mark.parametrize("measure,key,expected", [
    ("sum(decimal_orders.amount)", "decimal_orders.amount_sum", Decimal("90071992547409.93")),
    ("sum(decimal_orders.short_amount)", "decimal_orders.short_amount_sum", Decimal("900719925474.0993")),
])
async def test_decimal_sum_preserves_exact_value(_trino_decimal_storage, measure: str, key: str, expected: Decimal) -> None:
    engine = SlayerQueryEngine(storage=_trino_decimal_storage)
    query = SlayerQuery.model_validate({"population": "decimal_orders", "metrics": [{"metric": measure}]})
    result = await engine.execute(query=query)
    assert " AS DOUBLE" not in (result.sql or "").upper(), result.sql
    assert isinstance(result.data[0][key], Decimal)
    assert result.data[0][key] == expected


# ---------------------------------------------------------------------------
# Per-statement timeout: query_max_run_time on the driver connection
# ---------------------------------------------------------------------------

# Runs for many seconds, bounded so a missing timeout fails rather than hangs.
_SLOW_SQL = (
    "SELECT count(*) FROM UNNEST(sequence(1, 10000)) a(x) CROSS JOIN UNNEST(sequence(1, 10000)) b(y) "
    "CROSS JOIN UNNEST(sequence(1, 100)) c(z) WHERE x * y * z % 7 = 3"
)
_SHOW_RUN_TIME = "SHOW SESSION LIKE 'query_max_run_time'"
_DURATION_UNITS = {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}


def _seconds(text: str) -> float:
    match = re.fullmatch(r"\s*([\d.]+)\s*([a-z]+)\s*", text)
    assert match, text
    return float(match[1]) * _DURATION_UNITS[match[2]]


def _run_time_row(row: Any) -> dict[str, str]:
    """``SHOW SESSION`` row as ``{"value": ..., "default": ...}``."""
    items = row.items() if isinstance(row, dict) else zip(("name", "value", "default"), row)
    return {str(k).lower(): str(v) for k, v in items}


def _pooled_run_time(client: SlayerSQLClient) -> dict[str, str]:
    with client._get_sync_engine_for_client().connect() as conn:
        return _run_time_row(tuple(conn.exec_driver_sql(_SHOW_RUN_TIME).one()))


def _configured_ds(container) -> DatasourceConfig:
    props = quote(json.dumps({"query_max_run_time": "30m"}))
    return DatasourceConfig(
        name="trino_configured", type="trino",
        connection_string=f"{_url(container, 'default')}?session_properties={props}",
    )


def _spy_run_time(monkeypatch: pytest.MonkeyPatch) -> list[str | None]:
    """Record ``query_max_run_time`` on the driver connection right after the dialect sets it."""
    seen: list[str | None] = []
    dialect_cls = type(dialect_for_ds_type("trino"))
    real_set = dialect_cls.set_connection_timeout

    def spy(self, dbapi_connection: Any, timeout_seconds: int) -> object:
        prior = real_set(self, dbapi_connection, timeout_seconds)
        seen.append(dbapi_connection._client_session.properties.get("query_max_run_time"))
        return prior

    monkeypatch.setattr(dialect_cls, "set_connection_timeout", spy)
    return seen


def _set_session_count(container) -> int:
    ((count,),) = _run(container, [
        "SELECT count(*) FROM system.runtime.queries WHERE upper(trim(query)) LIKE 'SET SESSION%'",
    ])
    return int(count)


@pytest.mark.integration
@pytest.mark.timeout(240)
class TestTrinoStatementTimeout:
    async def test_session_property_in_force_during_query(self, trino_container) -> None:
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        row = _run_time_row((await client.execute(sql=_SHOW_RUN_TIME, timeout_seconds=120)).rows[0])
        assert _seconds(row["value"]) == 120

    async def test_timeout_stops_long_query(self, trino_container) -> None:
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        started = time.monotonic()
        with pytest.raises(Exception, match="EXCEEDED_TIME_LIMIT"):
            await client.execute(sql=_SLOW_SQL, timeout_seconds=1)
        assert time.monotonic() - started < 30

    def test_timeout_stops_long_query_sync(self, trino_container) -> None:
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        started = time.monotonic()
        with pytest.raises(Exception, match="EXCEEDED_TIME_LIMIT"):
            client.execute_sync(_SLOW_SQL, timeout_seconds=1)
        assert time.monotonic() - started < 30

    def test_setting_restored_on_pooled_connection(self, trino_container) -> None:
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        prior = _pooled_run_time(client)
        assert prior["value"] == prior["default"]
        client.execute_sync("SELECT 1", timeout_seconds=1)
        assert _pooled_run_time(client) == prior

    def test_setting_restored_after_timed_query_raised(self, trino_container) -> None:
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        prior = _pooled_run_time(client)
        with pytest.raises(Exception, match="EXCEEDED_TIME_LIMIT"):
            client.execute_sync(_SLOW_SQL, timeout_seconds=1)
        assert _pooled_run_time(client) == prior

    def test_configured_value_restored(self, trino_container) -> None:
        client = SlayerSQLClient(datasource=_configured_ds(trino_container))
        prior = _pooled_run_time(client)
        assert _seconds(prior["value"]) == 1800
        with pytest.raises(Exception, match="EXCEEDED_TIME_LIMIT"):
            client.execute_sync(_SLOW_SQL, timeout_seconds=1)
        assert _pooled_run_time(client) == prior

    async def test_no_set_session_sent(self, trino_container) -> None:
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        before = _set_session_count(trino_container)
        await client.execute(sql="SELECT 1", timeout_seconds=30)
        client.execute_sync("SELECT 2", timeout_seconds=30)
        assert _set_session_count(trino_container) == before

    async def test_type_probe_is_timed(self, trino_container, monkeypatch: pytest.MonkeyPatch) -> None:
        seen = _spy_run_time(monkeypatch)
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        prior = _pooled_run_time(client)
        types = await client.get_result_column_types(_ONE_PROBE)
        assert {name: t.type for name, t in types.items()} == {"x": DataType.INTEGER}
        assert seen == ["60s"]
        assert _pooled_run_time(client) == prior

    def test_sync_type_probe_is_timed(self, trino_container, monkeypatch: pytest.MonkeyPatch) -> None:
        seen = _spy_run_time(monkeypatch)
        client = SlayerSQLClient(datasource=_ds_config(trino_container, "default"))
        prior = _pooled_run_time(client)
        types = get_result_column_types_sync(
            _ONE_PROBE, engine=client._get_sync_engine_for_client(), db_type="trino", datasource_name=_DS,
        )
        assert {name: t.type for name, t in types.items()} == {"x": DataType.INTEGER}
        assert seen == ["60s"]
        assert _pooled_run_time(client) == prior


# ---------------------------------------------------------------------------
# Mode-B date functions (the shared oracle matrix + spec scenarios)
# ---------------------------------------------------------------------------

_DATE_CASES = matrix_cases()
assert len(_DATE_CASES) == 118


@pytest.fixture(scope="module")
def _trino_dates_storage(trino_container, tmp_path_factory):
    seed = server_seed_statements("trino", today=datetime.now(timezone.utc).date())
    with _seeded_schema(trino_container, seed) as schema:
        yield _storage(
            str(tmp_path_factory.mktemp("trino_dates")), _ds_config(trino_container, schema),
            all_datasets(data_source=_DS),
        )


@pytest.fixture
def trino_dates(_trino_dates_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_trino_dates_storage)


async def _order_value(engine: SlayerQueryEngine, expr: str, *, order_id: int) -> Any:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.id", {"field": expr, "alias": "v"}],
    }))
    return {int(r["orders.id"]): r["v"] for r in resp.data}[order_id]


@pytest.mark.integration
class TestTrinoDateFunctions:
    @pytest.mark.parametrize("case", _DATE_CASES, ids=[c.case_id for c in _DATE_CASES])
    async def test_matrix(self, trino_dates: SlayerQueryEngine, case: DateCase) -> None:
        assert_case((await trino_dates.execute(matrix_query(case))).data, case)

    async def test_scenarios(self, trino_dates: SlayerQueryEngine) -> None:
        await check_server_scenarios(trino_dates)

    @pytest.mark.parametrize("count,unit,expected", [
        (2, "hour", datetime(2024, 3, 1, 2, 0)),
        (-90, "minute", datetime(2024, 2, 29, 22, 30)),
        (30, "second", datetime(2024, 3, 1, 0, 0, 30)),
    ])
    async def test_sub_day_offset_of_a_date(
        self, trino_dates: SlayerQueryEngine, count: int, unit: str, expected: datetime,
    ) -> None:
        expr = f"date_add(orders.order_date, {count}, '{unit}')"
        assert_value(await _order_value(trino_dates, expr, order_id=1), expected, where=expr)

    async def test_iso_calendar_parts(self, trino_dates: SlayerQueryEngine) -> None:
        """Order 4 is 2024-12-30, a Monday in ISO week 1 of 2025."""
        assert await _order_value(trino_dates, "date_part('iso_year', orders.order_date)", order_id=4) == 2025
        assert await _order_value(trino_dates, "date_part('day_of_week', orders.order_date)", order_id=4) == 1

    async def test_hourly_time_dimension_keeps_the_hour(self, trino_dates: SlayerQueryEngine) -> None:
        resp = await trino_dates.execute(SlayerQuery.model_validate({
            "population": "dt", "dimensions": ["dt.id"],
            "time_dimensions": [{"field": "dt.t1", "granularity": "hour"}],
        }))
        buckets = {int(r["dt.id"]): r["dt.t1"] for r in resp.data}
        assert str(buckets[1])[:19] == "2024-01-31 23:00:00"
        assert str(buckets[4])[:19] == "2024-06-02 10:00:00"


@pytest.mark.integration
class TestTrinoTruncation:
    """ROUND and ABS overflow at an integer's limits; ROUND takes INTEGER digits only."""

    @pytest.mark.parametrize(("expr", "expected"), [
        ("trunc(2147483647, -1)", 2147483640), ("trunc(-27, -1)", -20), ("trunc(orders.id * 1000 + 7, -1)", 1000),
        ("trunc(2.789, CAST(orders.id AS BIGINT))", 2.7), ("round(2.789, CAST(orders.id AS BIGINT))", 2.8),
        ("trunc(2, CAST(2147483648 AS BIGINT))", 2), ("round(2.5, CAST(-2147483649 AS BIGINT))", 0),
        ("trunc(2.5, 2147483648)", 2.5), ("trunc(2.5, 50)", 2.5), ("trunc(2.5, -50)", 0),
        ("trunc(2.5, -38)", 0), ("trunc(2.5, 38)", 2.5),
    ])
    async def test_value(self, trino_dates: SlayerQueryEngine, expr: str, expected: float) -> None:
        assert await _order_value(trino_dates, expr, order_id=1) == pytest.approx(expected)


# ---------------------------------------------------------------------------
# Time spine and custom granularities
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _trino_spine_storage(trino_container, tmp_path_factory):
    with _seeded_schema(trino_container, server_statements("trino")) as schema:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("trino_spine")))
        base = _ds_config(trino_container, schema)
        for name, models in (("tr", server_datasets(data_source="tr")), ("tr_ts", server_datasets_ts(data_source="tr_ts"))):
            run_sync(storage.save_datasource(with_granularities(base, name=name)))
            for model in models:
                run_sync(storage.save_dataset(model))
        yield storage


@pytest.mark.integration
class TestTrinoTimeSpine:
    async def test_scenarios(self, _trino_spine_storage) -> None:
        await check_all(SlayerQueryEngine(storage=_trino_spine_storage), data_source="tr", ts_data_source="tr_ts")

    @pytest.mark.parametrize("size", [1, 10_000, 25_001])
    def test_integer_sequence_spans_the_sequence_cap(self, trino_container, size: int) -> None:
        sequence = dialect_for_ds_type("trino").build_integer_sequence(size=size).sql(dialect="trino")
        rows = _run(trino_container, [f"SELECT count(*), count(DISTINCT i), min(i), max(i) FROM ({sequence}) AS s"])
        assert rows == [[size, size, 0, size - 1]]

    @pytest.mark.parametrize("size", [101, 1_000, 1_234])
    def test_integer_sequence_digits_cover_the_range(self, trino_container, monkeypatch: pytest.MonkeyPatch, size: int) -> None:
        monkeypatch.setattr(trino_dialect_module, "_SEQUENCE_MAX", 10)  # 3+ digit factors at small sizes
        self.test_integer_sequence_spans_the_sequence_cap(trino_container, size)


# ---------------------------------------------------------------------------
# One logical bucket type; a DATE meeting a TIMESTAMP reads as midnight
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _trino_logical_types_storage(trino_container, tmp_path_factory):
    with _seeded_schema(trino_container, logical_type_statements("trino")) as schema:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("trino_logical_types")))
        base = _ds_config(trino_container, schema)
        run_sync(storage.save_datasource(logical_type_granularities(base, name="tr_lt")))
        for model in logical_type_datasets(data_source="tr_lt"):
            run_sync(storage.save_dataset(model))
        yield storage


@pytest.mark.integration
class TestTrinoLogicalTypes:
    async def test_bucket_matrix(self, _trino_logical_types_storage) -> None:
        await check_bucket_matrix(SlayerQueryEngine(storage=_trino_logical_types_storage), backend="trino", data_source="tr_lt")

    async def test_mixed_date_timestamp(self, _trino_logical_types_storage) -> None:
        await check_mixed(SlayerQueryEngine(storage=_trino_logical_types_storage), backend="trino", data_source="tr_lt")


@pytest.mark.integration
def test_every_trino_alias_failure_is_quoted(trino_container) -> None:
    with _seeded_schema(trino_container, ["CREATE TABLE kw_probe (a INTEGER)"]) as schema:
        with disposable_engine(_url(trino_container, schema)) as engine:
            assert unquoted_alias_failures(
                dialect="trino", words=keyword_universe(), table="kw_probe", column="a",
                fails=sa_statement_fails(engine), workers=8,
            ) == []


# ---------------------------------------------------------------------------
# Portable Mode-B library (spec: queries/scalar-functions, regex, json, mixed-type-coercion, string-matching)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _trino_dev2120_storage(trino_container, tmp_path_factory):
    with _seeded_schema(trino_container, dev2120_table_statements(LIB, dialect="trino")) as schema:
        yield _storage(
            str(tmp_path_factory.mktemp("trino_dev2120")), _ds_config(trino_container, schema),
            [lib_dataset(data_source=_DS)],
        )


@pytest.mark.integration
class TestTrinoPortableLibrary:
    async def test_library(self, _trino_dev2120_storage) -> None:
        await check_library(SlayerQueryEngine(storage=_trino_dev2120_storage))


# ---------------------------------------------------------------------------
# Window functions (spec: queries/window-functions › Every database runs the required windows or refuses
# with a typed error)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _trino_windows_storage(trino_container, tmp_path_factory):
    with _seeded_schema(trino_container, window_statements("trino")) as schema:
        yield _storage(
            str(tmp_path_factory.mktemp("trino_windows")), _ds_config(trino_container, schema),
            window_datasets(data_source=_DS),
        )


@pytest.fixture
def trino_windows(_trino_windows_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_trino_windows_storage)


@pytest.mark.integration
class TestTrinoWindows:
    @pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
    async def test_the_matrix(self, trino_windows: SlayerQueryEngine, case: WindowCase) -> None:
        await check_case(trino_windows, case)


# ---------------------------------------------------------------------------
# List fields (spec: models/list-columns, queries/list-functions, queries/list-children, aggregations/collect)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _trino_lists(trino_container, tmp_path_factory):
    statements = [*contractors_statements(dialect="trino"), *assignments_statements(dialect="trino"),
                  *mixed_numbers_statements(dialect="trino")]
    with _seeded_schema(trino_container, statements) as schema:
        ds = _ds_config(trino_container, schema)
        yield _storage(str(tmp_path_factory.mktemp("trino_lists")), ds,
                       [contractors_dataset(data_source=_DS), assignments_dataset(data_source=_DS),
                        mixed_numbers_dataset(data_source=_DS)]), ds


@pytest.mark.integration
class TestTrinoLists:
    async def test_lists(self, _trino_lists) -> None:
        await check_lists(SlayerQueryEngine(storage=_trino_lists[0]), dialect="trino")

    async def test_mixed_numeric_lists(self, _trino_lists) -> None:
        await check_mixed_numbers(SlayerQueryEngine(storage=_trino_lists[0]))

    def test_list_columns_ingested(self, _trino_lists) -> None:
        model = _ingested(_trino_lists[1], "contractors")
        typed = {c.name: (c.datatype, c.element_type) for c in model.fields if c.name in ("skills", "scores")}
        assert typed == {"skills": (DataType.ARRAY, DataType.STRING), "scores": (DataType.ARRAY, DataType.INTEGER)}


@pytest.fixture(scope="module")
def _trino_array_agg(trino_container, tmp_path_factory):
    with _seeded_schema(trino_container, array_agg_statements(dialect="trino")) as schema:
        ds = _ds_config(trino_container, schema)
        yield _storage(str(tmp_path_factory.mktemp("trino_array_agg")), ds, [array_agg_orders(data_source=_DS)])


@pytest.mark.integration
async def test_array_agg_same_value(_trino_array_agg) -> None:
    """Spec: Same value on every supporting database."""
    await check_array_agg(SlayerQueryEngine(storage=_trino_array_agg))


# ---------------------------------------------------------------------------
# A warm statement costs one request
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.parametrize("path", PATHS)
def test_warm_statement_costs_one_request(trino_container, _trino_base, path: str) -> None:
    ((since,),) = _run(trino_container, ["SELECT current_timestamp"])
    run_three(
        SlayerSQLClient(datasource=_ds_config(trino_container, _trino_base[1])), path=path,
        sql=lambda marker: f"SELECT '{marker}' AS m",
    )
    started = _run(trino_container, [
        "SELECT query FROM system.runtime.queries"
        f" WHERE created >= from_iso8601_timestamp('{since.isoformat()}') ORDER BY query_id",
    ])
    assert_one_request_each([query for (query,) in started])


# ---------------------------------------------------------------------------
# A schema whose name holds a dot (spec: database/client-contract, models/table-names)
# ---------------------------------------------------------------------------

_DOTTED = f'{_DOTTED_CATALOG}."sales.v1"'
_DOTTED_DDL = [
    f"CREATE SCHEMA {_DOTTED}",
    f"CREATE TABLE {_DOTTED}.customers (id INTEGER, name VARCHAR)",
    f"CREATE TABLE {_DOTTED}.orders (id INTEGER, customer_id INTEGER, code VARCHAR, amount INTEGER)",
    f"INSERT INTO {_DOTTED}.customers VALUES (1, 'a'), (2, 'b')",
    f"INSERT INTO {_DOTTED}.orders VALUES (1, 1, 'x', 10), (2, 2, 'y', 20)",
    f"CREATE VIEW {_DOTTED}.orders_v AS SELECT * FROM {_DOTTED}.orders",
]


@pytest.fixture(scope="module")
def dotted_ds(trino_container) -> Generator[DatasourceConfig]:
    _run(trino_container, _DOTTED_DDL, catalog=_DOTTED_CATALOG)
    try:
        yield _ds_config(trino_container, "default", catalog=_DOTTED_CATALOG)
    finally:
        engine_factory.reset_cache()
        _run(trino_container, [f"DROP VIEW {_DOTTED}.orders_v", f"DROP TABLE {_DOTTED}.orders",
                               f"DROP TABLE {_DOTTED}.customers", f"DROP SCHEMA {_DOTTED}"],
             catalog=_DOTTED_CATALOG)


@pytest.mark.integration
class TestTrinoDottedSchema(DottedSchemaChecks):
    seed = Seed(keys=False, table_comment=False)


# ---------------------------------------------------------------------------
# Names compare after lower-casing (spec: models/table-names, models/schema-drift)
# ---------------------------------------------------------------------------


@pytest.mark.integration
async def test_a_case_differing_spelling_is_the_same_table(trino_container) -> None:
    """Spec: models/schema-drift › A case-differing spelling on Trino."""
    with _seeded_schema(trino_container, ["CREATE TABLE orders (id INTEGER, amount INTEGER)"]) as schema:
        ds = _ds_config(trino_container, schema)
        model = SlayerDataset(name="orders", source=ossie_spelling(f"{schema.capitalize()}.Orders", read="trino"), data_source=ds.name, fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="amount", expression="amount", datatype=DataType.INTEGER),
        ])
        client = SlayerSQLClient(datasource=ds)
        try:
            entries = await validate_datasource(datasource=ds, datasets=[model], client=client)
        finally:
            await client.aclose()
            client.close()
    assert entries == []


@pytest.mark.integration
def test_json_column_cells_are_the_servers_json_text(trino_container) -> None:
    with _seeded_schema(trino_container, []) as schema:
        check_json_cells(
            _ds_config(trino_container, schema),
            "SELECT JSON '{\"a\":1}' AS o, JSON 'null' AS jn, CAST(NULL AS JSON) AS sn",
        )


# ---------------------------------------------------------------------------
# Exact decimals (spec: queries/exact-decimals)
# ---------------------------------------------------------------------------
@pytest.fixture
def trino_decimals_env(trino_container, tmp_path):
    with _seeded_schema(trino_container, decimal_statements("trino")) as schema:
        storage = _storage(str(tmp_path), _ds_config(trino_container, schema), [big_dataset(data_source=_DS)])
        yield SlayerQueryEngine(storage=storage)


@pytest.mark.integration
async def test_decimals_are_exact_trino(trino_decimals_env: SlayerQueryEngine) -> None:
    await check_decimal_scenarios(trino_decimals_env, dialect="trino")
