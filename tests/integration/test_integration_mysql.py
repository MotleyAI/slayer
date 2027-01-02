"""Integration tests using a real MySQL database via testcontainers.

Mirror of test_integration_postgres.py, exercising the MySQL
dialect's variance-decomposition path for corr/covar_*, the MySQL-specific
``VAR_SAMP``/``VAR_POP`` Anonymous overrides, and median/percentile interpolated
over windows. ``test_integration_mariadb.py`` runs this suite against MariaDB through the ``flavour`` fixture.

Skipped silently when:
- ``testcontainers[mysql]`` is not installed (importorskip)
- The Docker daemon is unreachable (autouse session fixture)

The CI workflow at .github/workflows/integration-mysql.yml asserts
``import testcontainers.mysql`` before invoking pytest so a missing extra
in CI surfaces as a workflow failure, not a silent skip.
"""

import asyncio
import contextlib
import json
import math as _math
import statistics
from datetime import date, time, timedelta
import tempfile
from collections.abc import Generator, Iterator
import uuid
from typing import Any, Optional

import pytest

import sqlalchemy as sa
import sqlglot
from sqlglot import exp as sqlglot_exp
from pydantic import BaseModel, ConfigDict
from sqlalchemy.exc import DBAPIError
from sqlalchemy.engine.url import make_url
from tests.integration._json_cells import check_json_cells
from tests.integration._live_env import skip_unavailable
from tests._dev1737_fixtures import (
    DateCase,
    TableSpec,
    all_datasets,
    assert_case,
    check_server_scenarios,
    matrix_cases,
    matrix_query,
    server_seed_statements,
    server_table_statements,
)
from tests._dev2000_fixtures import (
    DS as TZ_DS,
    MARKS as TZ_MARKS,
    NY as TZ_NY,
    ROWS as TZ_ROWS,
    TOKYO as TZ_TOKYO,
    amount as tz_amount,
    day as tz_day,
    instant_typing_queries,
    local as tz_local,
    marks_dataset as tz_marks_dataset,
    orders_dataset as tz_orders_dataset,
    orders_naive_instant_dataset,
    row_values,
)
from tests._engine_helpers import disposable_engine, owned_query_engine
from tests._dotted_schema import TABLE_COMMENT, DottedSchemaChecks, Seed
from tests._non_null_ingestion import NonNullIngestionChecks, non_null_ddl
from tests._reserved_alias_probe import keyword_universe, unquoted_alias_failures
from tests.integration import _dev2458_matrix as dev2458

from slayer.async_utils import run_sync
from slayer.core import errors as core_errors
from slayer.core.enums import DataType, RelationshipCardinality, TimeGranularity
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import (
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    SlayerDataset,
)
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.core.source_names import ossie_spelling
from slayer.live_schema import ingestion
from slayer.live_schema.schema_drift import WholeDatasetDelete, validate_datasource
from slayer.live_schema.schema_scope import IngestScope, resolve_ingest_scope
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database import client as client_module
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.sql.dialects.reflection import TableLocation
from slayer.storage.yaml_storage import YAMLStorage
from tests.integration._dev2015_server import (
    check_all,
    check_quarter_hour_year,
    server_datasets,
    server_datasets_ts,
    server_statements,
    with_granularities,
)
from tests._dev2018_fixtures import (
    check_bucket_matrix,
    check_mixed,
    server_datasets as logical_type_datasets,
    server_statements as logical_type_statements,
    with_granularities as logical_type_granularities,
)
from tests._cast_fixtures import check_author_casts, check_boolean_casts, check_try_cast_targets
from tests._dev2101_fixtures import (
    check_filtered_aggregations,
    check_null_ordering,
    check_server_forms,
    check_try_cast,
    dev2101_datasets,
    seed_server as dev2101_seed_server,
)
from tests._dev2120_fixtures import (
    DOCS_ROWS,
    LIB,
    REFUSED_FUNCTIONS,
    check_library,
    check_native_json,
    lib_dataset,
    lib_query,
    patch_profile,
    server_table_statements as dev2120_table_statements,
)
from tests._dev2015_fixtures import m as spine_metric, spine_query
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
from tests._dev2457_matrix import (
    CASE_IDS as WINDOW_CASE_IDS,
    CASES as WINDOW_CASES,
    WindowCase,
    assert_typed_refusal,
    check_case,
    window_values,
)
from tests.integration._consecutive_periods_calendar import (
    CALENDAR_CASES,
    assert_calendar_streak,
    seed_statements,
    streak_dataset,
)
from tests.integration._one_request import PATHS, assert_one_request_each, run_three
from tests._exact_decimal_fixtures import big_dataset, check_decimal_scenarios, decimal_statements

pytest.importorskip("testcontainers.mysql")

import aiomysql  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
import pymysql  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.mysql import MySqlContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above


# ---------------------------------------------------------------------------
# Docker availability
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session", autouse=True)
def _docker_available_or_skip():
    """Skip the entire module if the Docker daemon isn't reachable.

    Local-only convenience — kept out of conftest.py so the gate stays
    coupled to this suite, not adjacent ones. CI runners always have
    Docker; this fixture is a no-op there.
    """
    try:
        import docker  # noqa: PLC0415  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        skip_unavailable(f"Docker not available: {exc}")


# ---------------------------------------------------------------------------
# Container lifecycle
# ---------------------------------------------------------------------------


class Flavour(BaseModel):
    """The server the suite runs against."""

    model_config = ConfigDict(frozen=True)

    ds_type: str
    image: str
    #: The name a refusal gives the database.
    database_name: str
    #: The prefix of the image's environment variables.
    env_prefix: str
    #: The set-operation scenario's reported server versions, each with whether ``INTERSECT ALL`` runs natively.
    set_operation_versions: tuple[tuple[Optional[tuple[int, int, int]], bool], ...]
    #: Selects ``o`` (``{"a": 1}``), ``jn`` (JSON null) and ``sn`` (SQL NULL) as the server's JSON values.
    json_cells_sql: str
    #: Whether those cells arrive typed JSON (MariaDB's JSON is ``LONGTEXT``).
    json_cells_typed: bool = True


MYSQL = Flavour(
    ds_type="mysql", image="mysql:8.0", database_name="MySQL", env_prefix="MYSQL",
    set_operation_versions=(((8, 0, 30), False), ((8, 0, 31), True), (None, False)),
    json_cells_sql="SELECT CAST('{\"a\":1}' AS JSON) AS o, CAST('null' AS JSON) AS jn, CAST(NULL AS JSON) AS sn",
)


def mariadb(image: str) -> Flavour:
    return Flavour(
        ds_type="mariadb", image=image, database_name="MariaDB", env_prefix="MARIADB",
        set_operation_versions=(((10, 4, 34), False), ((10, 5, 0), True), (None, False)),
        json_cells_sql="SELECT JSON_OBJECT('a', 1) AS o, JSON_EXTRACT('null', '$') AS jn, NULL AS sn",
        json_cells_typed=False,
    )


#: The per-pull-request MariaDB legs (read-only sessions, timeouts, time of day).
MARIADB_LEG = mariadb("mariadb:11.4")


class Server(BaseModel):
    """A running container and the flavour it serves."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    container: Any
    flavour: Flavour

    def get_container_host_ip(self) -> str:
        return self.container.get_container_host_ip()

    def get_exposed_port(self, port: int) -> str:
        return self.container.get_exposed_port(port)


def server_container(flavour: Flavour, *, command: Optional[str] = None, skip_tz_tables: bool = False) -> MySqlContainer:
    container = MySqlContainer(
        flavour.image,
        username="slayer",
        password="slayer",  # NOSONAR(S2068) — testcontainer credentials, not real secrets
        dbname="slayer_root",
        root_password="root",  # NOSONAR(S2068) — testcontainer credentials, not real secrets
    )
    if command is not None:
        container = container.with_command(command)
    return container.with_env(f"{flavour.env_prefix}_INITDB_SKIP_TZINFO", "1") if skip_tz_tables else container


@pytest.fixture(scope="session")
def flavour() -> Flavour:
    return MYSQL


@pytest.fixture(scope="session")
def mysql_container(flavour: Flavour) -> Iterator[Server]:
    """Session-scoped server of the flavour. Starts once, tears down at end."""
    with server_container(flavour) as c:
        yield Server(container=c, flavour=flavour)


def _admin_connect(mysql_container, *, dbname: str = "mysql"):
    """Open a root pymysql connection to the container."""
    host = mysql_container.get_container_host_ip()
    port = int(mysql_container.get_exposed_port(3306))
    return pymysql.connect(
        host=host,
        port=port,
        user="root",
        password="root",  # NOSONAR(S6437,S2068) — testcontainer root password, not a real credential
        database=dbname,
        autocommit=True,
    )


def _create_module_db(mysql_container) -> str:
    """Create a fresh per-module database and return its name."""
    db_name = f"test_{uuid.uuid4().hex[:12]}"
    conn = _admin_connect(mysql_container)
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE DATABASE `{db_name}`")
            cur.execute(
                f"GRANT ALL PRIVILEGES ON `{db_name}`.* TO 'slayer'@'%'"
            )
            cur.execute("FLUSH PRIVILEGES")
    finally:
        conn.close()
    return db_name


def _drop_module_db(mysql_container, db_name: str) -> None:
    """Dispose any cached SA engines pointing at this DB, then drop it."""
    # Dispose cached SA engines so pyodbc/pymysql pools release their
    # connections before DROP DATABASE — otherwise MySQL may keep waiting.
    for engine in engine_factory._engine_cache.values():
        engine.dispose()
    engine_factory.reset_cache()

    conn = _admin_connect(mysql_container)
    try:
        with conn.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS `{db_name}`")
    finally:
        conn.close()


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=sql_client, **kwargs)
    finally:
        await sql_client.aclose()
        sql_client.close()


def _ds_config(mysql_container: Server, db_name: str) -> DatasourceConfig:
    """Build a slayer DatasourceConfig pointing at the given DB."""
    host = mysql_container.get_container_host_ip()
    port = int(mysql_container.get_exposed_port(3306))
    return DatasourceConfig(
        name="testmysql",
        type=mysql_container.flavour.ds_type,
        host=host,
        port=port,
        database=db_name,
        username="slayer",
        password="slayer",  # NOSONAR(S2068) — testcontainer credentials, not real secrets
    )


# ---------------------------------------------------------------------------
# Base orders/customers fixtures (mirror of pg_env)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _mysql_env_storage(mysql_container, tmp_path_factory):
    """Module-scoped: per-module MySQL DB seeded with orders + customers
    (InnoDB, with FK), plus a YAMLStorage with both datasets pre-saved.
    """
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE customers (
                        id INTEGER PRIMARY KEY,
                        name VARCHAR(255) NOT NULL,
                        region VARCHAR(255) NOT NULL
                    ) ENGINE=InnoDB
                """)
                cur.execute("""
                    CREATE TABLE orders (
                        id INTEGER PRIMARY KEY,
                        status VARCHAR(255) NOT NULL,
                        amount DECIMAL(10,2) NOT NULL,
                        customer_id INTEGER,
                        created_at DATETIME NOT NULL,
                        FOREIGN KEY (customer_id) REFERENCES customers(id)
                    ) ENGINE=InnoDB
                """)
                cur.executemany(
                    "INSERT INTO customers VALUES (%s, %s, %s)",
                    [(1, "Acme Corp", "US"), (2, "Globex", "EU"), (3, "Initech", "US")],
                )
                cur.executemany(
                    "INSERT INTO orders VALUES (%s, %s, %s, %s, %s)",
                    [
                        (1, "completed", 100, 1, "2024-01-15 10:00:00"),
                        (2, "completed", 200, 1, "2024-01-20 11:00:00"),
                        (3, "pending", 50, 2, "2024-02-10 09:00:00"),
                        (4, "completed", 150, 2, "2024-02-15 14:00:00"),
                        (5, "cancelled", 75, 3, "2024-03-01 08:00:00"),
                        (6, "pending", 300, 3, "2024-03-10 16:00:00"),
                    ],
                )
                for stmt in seed_statements(timestamp_type="DATETIME"):
                    cur.execute(stmt)
        finally:
            conn.close()

        tmpdir = str(tmp_path_factory.mktemp("mysql_env"))
        storage = YAMLStorage(base_dir=tmpdir)
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))

        orders_model = SlayerDataset(
            name="orders",
            source="orders",
            data_source="testmysql",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
                DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
                DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                DatasetField(name="total", expression="amount", datatype=DataType.FLOAT),
                DatasetField(name="avg_amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
        customers_model = SlayerDataset(
            name="customers",
            source="customers",
            data_source="testmysql",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="region", expression="region", datatype=DataType.STRING),
            ], primary_key=['id'],
        )
        run_sync(storage.save_dataset(orders_model))
        run_sync(storage.save_dataset(customers_model))
        run_sync(storage.save_dataset(streak_dataset("testmysql")))

        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.fixture
def mysql_env(_mysql_env_storage) -> SlayerQueryEngine:
    """Per-test SlayerQueryEngine wrapping the module-scoped storage. The
    engine is recreated per-test because its async SA engine binds to the
    current event loop (slayer/database/client.py:148)."""
    return SlayerQueryEngine(storage=_mysql_env_storage)


@pytest.mark.integration
class TestMySQLQueries:
    async def test_count_all(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "count(orders.*)"}]})
        result = await mysql_env.execute(query=query)
        assert result.row_count == 1
        assert result.data[0]["orders._count"] == 6

    async def test_dev1933_regex_literal_extension_column(self, mysql_env: SlayerQueryEngine) -> None:
        """A dataset field holding a ``(?:...)`` regex literal and a ``%``
        LIKE pattern executes verbatim; text() misread ``:too`` as a bind parameter."""
        orders = await mysql_env.storage.get_dataset("orders")
        assert orders is not None
        await mysql_env.storage.save_dataset(orders.model_copy(update={"name": "orders_rx", "fields": [
            *orders.fields, DatasetField(name="rx", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="MYSQL", expression="CASE WHEN status LIKE '%pend%' OR status = '(?i)(?:too complicated|too complex)' THEN 1 ELSE 0 END")]), datatype=DataType.FLOAT),
        ]}))
        query = SlayerQuery(
            population="orders_rx",
            dimensions=[QueryDimension(field="orders_rx.rx")],
            metrics=[QueryMetric(metric="count(orders_rx.*)")],
        )
        result = await mysql_env.execute(query=query)
        by_rx = {int(r["orders_rx.rx"]): r["orders_rx._count"] for r in result.data}
        assert by_rx == {1: 2, 0: 4}

    async def test_sum_measure(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.total)"}]})
        result = await mysql_env.execute(query=query)
        assert float(result.data[0]["orders.total_sum"]) == 875.0  # NOSONAR(S1244) — sum of integer cents, exact-representable

    async def test_avg_measure(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "avg(orders.avg_amount)"}]})
        result = await mysql_env.execute(query=query)
        avg = float(result.data[0]["orders.avg_amount_avg"])
        assert abs(avg - 145.83) < 0.1

    async def test_group_by_status(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["orders.status"],
        })
        result = await mysql_env.execute(query=query)
        by_status = {r["orders.status"]: r["orders._count"] for r in result.data}
        assert by_status["completed"] == 3
        assert by_status["pending"] == 2
        assert by_status["cancelled"] == 1

    async def test_filter_equals(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.status == 'completed'"],
        })
        result = await mysql_env.execute(query=query)
        assert result.data[0]["orders._count"] == 3

    async def test_filter_gt(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.total > 100"],
        })
        result = await mysql_env.execute(query=query)
        assert result.data[0]["orders._count"] == 3

    async def test_trunc_executes(self, mysql_env: SlayerQueryEngine) -> None:
        """MySQL has no single-arg TRUNCATE — ``trunc(x)`` must reach
        the server as ``TRUNCATE(x, 0)`` (bare ``TRUNCATE(x)`` is a syntax
        error). Truncates toward zero: ``trunc(total / 40.0)`` is 2.5 -> 2 only
        for total = 100."""
        acceptance = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["trunc(orders.total) >= 100"],
        })
        result = await mysql_env.execute(query=acceptance)
        assert result.data[0]["orders._count"] > 0
        assert "TRUNCATE(" in (result.sql or ""), result.sql
        assert ", 0)" in (result.sql or ""), result.sql

        truncates = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["trunc(orders.total / 40.0) == 2"],
        })
        result = await mysql_env.execute(query=truncates)
        assert result.data[0]["orders._count"] == 1, result.sql

    async def test_order_by_desc(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["orders.status"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        })
        result = await mysql_env.execute(query=query)
        assert result.data[0]["orders.status"] == "completed"

    async def test_limit(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["orders.status"],
            "limit": 2,
        })
        result = await mysql_env.execute(query=query)
        assert result.row_count == 2

    async def test_multiple_measures(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.total)"}],
            "dimensions": ["orders.status"],
        })
        result = await mysql_env.execute(query=query)
        completed = next(r for r in result.data if r["orders.status"] == "completed")
        assert completed["orders._count"] == 3
        assert float(completed["orders.total_sum"]) == 450.0  # NOSONAR(S1244) — sum of integer cents, exact-representable

    async def test_time_dimension_month_granularity(self, mysql_env: SlayerQueryEngine) -> None:
        """MySQL supports DATE_FORMAT/DATE_TRUNC-via-sqlglot — this should
        return 3 months."""
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
        })
        result = await mysql_env.execute(query=query)
        assert result.row_count == 3

    async def test_time_dimension_with_date_range(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_at",
                "granularity": "month",
                "date_range": ["2024-01-01", "2024-02-28"],
            }],
        })
        result = await mysql_env.execute(query=query)
        total = sum(r["orders._count"] for r in result.data)
        assert total == 4

    async def test_composite_filter(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "filters": ["orders.status == 'completed' or orders.status == 'pending'"],
        })
        result = await mysql_env.execute(query=query)
        assert result.data[0]["orders._count"] == 5

    async def test_time_shift_with_date_range(self, mysql_env: SlayerQueryEngine) -> None:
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
        result = await mysql_env.execute(query=query)
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(375.0)
        assert float(result.data[0]["prev_month"]) == pytest.approx(200.0)

    async def test_consecutive_periods_with_boolean_predicate(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
            )],
            metrics=[
                QueryMetric(metric="sum(orders.total)"),
                QueryMetric(metric="consecutive_periods(sum(orders.total) > 200)", alias="positive_run"),
            ],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        result = await mysql_env.execute(query=query)
        assert [r["positive_run"] for r in result.data] == [1, 0, 1]

    @pytest.mark.parametrize("column,granularity", CALENDAR_CASES)
    async def test_consecutive_periods_breaks_on_calendar_gap(
        self, mysql_env: SlayerQueryEngine, column: str, granularity: str,
    ) -> None:
        await assert_calendar_streak(mysql_env, field=column, granularity=granularity)

    async def test_change_with_date_range(self, mysql_env: SlayerQueryEngine) -> None:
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
        result = await mysql_env.execute(query=query)
        assert result.row_count == 1
        assert float(result.data[0]["amount_change"]) == pytest.approx(175.0)

    async def test_change_pct_with_date_range(self, mysql_env: SlayerQueryEngine) -> None:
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
        result = await mysql_env.execute(query=query)
        assert result.row_count == 1
        assert float(result.data[0]["pct"]) == pytest.approx(0.875)

    async def test_multiple_date_range_shifts(self, mysql_env: SlayerQueryEngine) -> None:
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
        result = await mysql_env.execute(query=query)
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(200.0)
        assert float(result.data[0]["prev"]) == pytest.approx(300.0)
        assert float(result.data[0]["next"]) == pytest.approx(375.0)


@pytest.mark.integration
class TestAbsentValue:
    """A case-only mismatch is no absent value on a case-insensitive database (spec: queries/string-matching)."""

    STATUSES = ["completed", "pending", "cancelled"]

    async def _absent(self, storage: YAMLStorage, tmp_path, value: str) -> tuple[int, list[dict[str, Any]]]:
        datasource = await storage.get_datasource("testmysql")
        orders = await storage.get_dataset("orders", data_source="testmysql")
        assert datasource is not None
        assert orders is not None
        fresh = YAMLStorage(base_dir=str(tmp_path))
        sample = {"sampled": ", ".join(self.STATUSES), "sampled_values": self.STATUSES, "distinct_count": 3}
        await fresh.save_dataset(orders.model_copy(update={"fields": [
            f.model_copy(update=sample) if f.name == "status" else f for f in orders.fields]}), _validate=False)
        query = {"population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
                 "filters": [f"orders.status = '{value}'"]}
        async with owned_query_engine(storage=fresh, datasources=[datasource]) as engine:
            resp = await engine.execute(query)
        return int(resp.data[0]["n"]), [w.model_dump() for w in resp.warnings if w.kind == "absent_value"]

    async def test_a_case_only_mismatch_is_quiet(self, _mysql_env_storage, tmp_path) -> None:
        assert await self._absent(_mysql_env_storage, tmp_path, "Completed") == (3, [])

    async def test_a_missing_value_warns(self, _mysql_env_storage, tmp_path) -> None:
        n, found = await self._absent(_mysql_env_storage, tmp_path, "returned")
        assert n == 0
        assert [(w["field"], w["value"], w["negated"]) for w in found] == [("orders.status", "returned", False)]


# ---------------------------------------------------------------------------
# Cross-dataset + multistage
# ---------------------------------------------------------------------------


@pytest.fixture
def mysql_cross_dataset_env(mysql_container):
    """MySQL env with orders + customers (with score) and explicit relationship."""
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE customers (
                    id INTEGER PRIMARY KEY,
                    name VARCHAR(255) NOT NULL,
                    region VARCHAR(255) NOT NULL,
                    score DECIMAL(5,2) NOT NULL
                ) ENGINE=InnoDB
            """)
            cur.execute("""
                CREATE TABLE orders (
                    id INTEGER PRIMARY KEY,
                    status VARCHAR(255) NOT NULL,
                    amount DECIMAL(10,2) NOT NULL,
                    customer_id INTEGER,
                    created_at DATETIME NOT NULL,
                    FOREIGN KEY (customer_id) REFERENCES customers(id)
                ) ENGINE=InnoDB
            """)
            cur.executemany(
                "INSERT INTO customers VALUES (%s, %s, %s, %s)",
                [(1, "Alice", "US", 90), (2, "Bob", "EU", 60), (3, "Charlie", "US", 80)],
            )
            cur.executemany(
                "INSERT INTO orders VALUES (%s, %s, %s, %s, %s)",
                [
                    (1, "completed", 100, 1, "2024-01-15 10:00:00"),
                    (2, "completed", 200, 1, "2024-01-20 11:00:00"),
                    (3, "pending", 50, 2, "2024-02-10 09:00:00"),
                    (4, "completed", 150, 2, "2024-02-15 14:00:00"),
                    (5, "completed", 300, 3, "2024-03-01 08:00:00"),
                    (6, "pending", 25, 1, "2024-03-10 16:00:00"),
                ],
            )
    finally:
        conn.close()

    tmpdir = tempfile.mkdtemp()
    storage = YAMLStorage(base_dir=tmpdir)
    run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
    run_sync(storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="testmysql",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="total", expression="amount", datatype=DataType.FLOAT),
        ], primary_key=['id'],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )))
    run_sync(storage.save_dataset(SlayerDataset(
        name="customers", source="customers", data_source="testmysql",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="avg_score", expression="score", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )))
    yield SlayerQueryEngine(storage=storage)
    _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestCrossModelAndMultistageMySQL:
    async def test_cross_model_measure(self, mysql_cross_dataset_env: SlayerQueryEngine) -> None:
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
            )],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="avg(customers.avg_score)")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        )
        result = await mysql_cross_dataset_env.execute(query=query)
        assert result.row_count == 3
        assert [float(r["customers.avg_score_avg"]) for r in result.data] == pytest.approx([90.0, 60.0, 85.0])

    async def test_query_list_named(self, mysql_cross_dataset_env: SlayerQueryEngine) -> None:
        inner = SlayerQuery(
            name="monthly", population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
            )],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        outer = SlayerQuery(population="monthly", metrics=[QueryMetric(metric="count(monthly.*)")])
        result = await mysql_cross_dataset_env.execute(query=[inner, outer])
        assert result.data[0]["monthly._count"] == 3

    async def test_create_model_from_query(self, mysql_cross_dataset_env: SlayerQueryEngine) -> None:
        source = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
            )],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        saved = await mysql_cross_dataset_env.create_dataset_from_query(query=source, name="mysql_monthly")
        assert saved.source_queries is not None
        result = await mysql_cross_dataset_env.execute(
            query=SlayerQuery(population="mysql_monthly", metrics=[QueryMetric(metric="count(mysql_monthly.*)")])
        )
        assert result.data[0]["mysql_monthly._count"] == 3

    async def test_sql_dimension(self, mysql_cross_dataset_env: SlayerQueryEngine) -> None:
        query = SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="CASE WHEN orders.amount > 100 THEN 'high' ELSE 'low' END", alias="tier")],
            metrics=[QueryMetric(metric="count(orders.*)")],
        )
        result = await mysql_cross_dataset_env.execute(query=query)
        by_tier = {r["tier"]: r["orders._count"] for r in result.data}
        assert by_tier["high"] == 3
        assert by_tier["low"] == 3


# ---------------------------------------------------------------------------
# Rollup ingestion (MySQL 8 + InnoDB exposes FK metadata via Inspector)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def mysql_ingest_env(mysql_container) -> Iterator[tuple[list[SlayerDataset], DatasourceConfig, None]]:
    """Set up tables with InnoDB FK relationships and ingest. If FK
    introspection returns nothing, fail the fixture with a clear reason —
    don't silently degrade. Module-scoped: tests destructure
    ``(models, ds, _)`` and build their own ephemeral storage.
    """
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE regions (
                        id INTEGER PRIMARY KEY,
                        name VARCHAR(255) NOT NULL
                    ) ENGINE=InnoDB
                """)
                cur.execute("""
                    CREATE TABLE customers (
                        id INTEGER PRIMARY KEY,
                        name VARCHAR(255) NOT NULL,
                        region_id INTEGER,
                        FOREIGN KEY (region_id) REFERENCES regions(id)
                    ) ENGINE=InnoDB
                """)
                cur.execute("""
                    CREATE TABLE orders (
                        id INTEGER PRIMARY KEY,
                        amount DECIMAL(10,2) NOT NULL COMMENT 'Order amount',
                        customer_id INTEGER,
                        FOREIGN KEY (customer_id) REFERENCES customers(id)
                    ) ENGINE=InnoDB COMMENT='All orders'
                """)
                cur.executemany("INSERT INTO regions VALUES (%s, %s)", [(1, "US"), (2, "EU")])
                cur.executemany(
                    "INSERT INTO customers VALUES (%s, %s, %s)",
                    [(1, "Acme", 1), (2, "Globex", 2), (3, "Initech", 1)],
                )
                cur.executemany(
                    "INSERT INTO orders VALUES (%s, %s, %s)",
                    [(1, 100, 1), (2, 200, 1), (3, 50, 2), (4, 150, 3)],
                )
        finally:
            conn.close()

        ds = _ds_config(mysql_container, db_name)

        # Validate FK introspection before ingest — if MySQL's Inspector
        # doesn't surface the FK metadata we declared, the rest of the
        # rollup tests are meaningless. Fail loudly with the actual count.
        with disposable_engine(ds.get_connection_string()) as sa_engine:
            inspector = sa.inspect(sa_engine)
            fks_on_orders = inspector.get_foreign_keys("orders")
        assert len(fks_on_orders) >= 1, (
            f"MySQL InnoDB FK introspection returned 0 FKs on 'orders' — "
            f"rollup tests cannot validate. Inspector output: {fks_on_orders!r}"
        )

        models = run_sync(_ingest(ds, schema=None))
        yield models, ds, None
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestRollupIngestionMySQL:
    def test_orders_has_own_columns_only(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        orders = next(m for m in models if m.name == "orders")
        col_names = [c.name for c in orders.fields]
        assert "id" in col_names
        assert "customer_id" in col_names
        assert "amount" in col_names
        assert not any("." in name for name in col_names)

    def test_orders_uses_sql_table_with_joins(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        orders = next(m for m in models if m.name == "orders")
        assert orders.source_table() is not None
        assert orders.source_query() is None
        assert len(orders.relationships) > 0

    def test_regions_has_no_rollup(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        regions = next(m for m in models if m.name == "regions")
        assert regions.source_table() is not None
        assert regions.source_query() is None

    async def test_rollup_query_group_by_customer(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, ds, _ = mysql_ingest_env
        tmpdir = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(ds)
        for m in models:
            await storage.save_dataset(m)
        engine = SlayerQueryEngine(storage=storage)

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

    async def test_rollup_query_group_by_region(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, ds, _ = mysql_ingest_env
        tmpdir = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(ds)
        for m in models:
            await storage.save_dataset(m)
        engine = SlayerQueryEngine(storage=storage)

        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.amount)"}],
            "dimensions": ["customers.regions.name"],
        })
        result = await engine.execute(query=query)
        by_region = {r["customers.regions.name"]: r for r in result.data}
        assert by_region["US"]["orders._count"] == 3
        assert by_region["EU"]["orders._count"] == 1
        assert float(by_region["US"]["orders.amount_sum"]) == 450.0  # NOSONAR(S1244) — sum of integer cents, exact-representable
        assert float(by_region["EU"]["orders.amount_sum"]) == 50.0  # NOSONAR(S1244) — sum of integer cents, exact-representable

    def test_orders_has_no_named_measures_after_ingest(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        orders = next(m for m in models if m.name == "orders")
        assert orders.metrics == []
        col_names = [c.name for c in orders.fields]
        assert "amount" in col_names

    # NOTE: ``test_dotted_dimension_single_hop`` is intentionally not ported —
    # its body would be identical to ``test_rollup_query_group_by_customer``
    # (Sonar python:S4144). The dotted single-hop path is already exercised by
    # the rollup query test; the multi-hop variant below covers transitive
    # resolution which is the part that genuinely differs.

    async def test_dotted_dimension_multi_hop(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, ds, _ = mysql_ingest_env
        tmpdir = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(ds)
        for m in models:
            await storage.save_dataset(m)
        engine = SlayerQueryEngine(storage=storage)
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["customers.regions.name"],
        })
        result = await engine.execute(query=query)
        by_region = {r["customers.regions.name"]: r["orders._count"] for r in result.data}
        assert by_region["US"] == 3
        assert by_region["EU"] == 1

    async def test_selective_joins_no_joined_dims(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, ds, _ = mysql_ingest_env
        tmpdir = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(ds)
        for m in models:
            await storage.save_dataset(m)
        engine = SlayerQueryEngine(storage=storage)
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "count(orders.*)"}]})
        result = await engine.execute(query=query)
        assert "LEFT JOIN" not in result.sql
        assert result.data[0]["orders._count"] == 4

    async def test_selective_joins_single_hop(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, ds, _ = mysql_ingest_env
        tmpdir = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(ds)
        for m in models:
            await storage.save_dataset(m)
        engine = SlayerQueryEngine(storage=storage)
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["customers.name"],
        })
        result = await engine.execute(query=query)
        assert "LEFT JOIN" in result.sql
        assert "customers" in result.sql
        assert "regions" not in result.sql

    async def test_selective_joins_transitive(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, ds, _ = mysql_ingest_env
        tmpdir = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_datasource(ds)
        for m in models:
            await storage.save_dataset(m)
        engine = SlayerQueryEngine(storage=storage)
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count(orders.*)"}],
            "dimensions": ["customers.regions.name"],
        })
        result = await engine.execute(query=query)
        assert "customers" in result.sql
        assert "regions" in result.sql

    def test_orders_has_joins_metadata(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        orders = next(m for m in models if m.name == "orders")
        join_targets = [j.to for j in orders.relationships]
        assert "customers" in join_targets
        assert "regions" not in join_targets
        for j in orders.relationships:
            assert len(j.column_pairs) >= 1
            for pair in j.column_pairs:
                assert len(pair) == 2

    def test_regions_has_no_joins(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        regions = next(m for m in models if m.name == "regions")
        assert regions.relationships == []

    async def test_joins_serialize_to_yaml(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        orders = next(m for m in models if m.name == "orders")
        tmpdir = tempfile.mkdtemp()
        storage = YAMLStorage(base_dir=tmpdir)
        await storage.save_dataset(orders)
        loaded = await storage.get_dataset("orders")
        assert len(loaded.relationships) == len(orders.relationships)
        for orig, loaded_j in zip(orders.relationships, loaded.relationships):
            assert orig.to == loaded_j.to
            assert orig.column_pairs == loaded_j.column_pairs


# ---------------------------------------------------------------------------
# Median / percentile — interpolated over windows
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestMySQLMedianPercentile:
    async def test_median(self, mysql_env: SlayerQueryEngine) -> None:
        # amounts = [100, 200, 50, 150, 75, 300] -> median 125
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "median(orders.total)"}]})
        result = await mysql_env.execute(query=query)
        assert float(result.data[0]["orders.total_median"]) == pytest.approx(125.0)

    async def test_percentile_quartiles(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "percentile(orders.total, p=0.25)"}, {"metric": "percentile(orders.total, p=0.75)"}],
        })
        row = (await mysql_env.execute(query=query)).data[0]
        assert float(row["orders.total_percentile_p_0_25"]) == pytest.approx(81.25)
        assert float(row["orders.total_percentile_p_0_75"]) == pytest.approx(187.5)

    async def test_median_grouped(self, mysql_env: SlayerQueryEngine) -> None:
        # completed: [100, 150, 200] -> 150; pending: [50, 300] -> 175; cancelled: [75] -> 75
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "median(orders.total)"}],
            "dimensions": ["orders.status"],
        })
        result = await mysql_env.execute(query=query)
        by_status = {r["orders.status"]: float(r["orders.total_median"]) for r in result.data}
        assert by_status == pytest.approx({"completed": 150, "pending": 175, "cancelled": 75})


@pytest.fixture(scope="module")
def _mysql_dev2458_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in dev2458.statements(dialect="mysql"):
                    cur.execute(stmt)
            conn.commit()
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_dev2458")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        for model in dev2458.datasets(data_source="testmysql"):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestMySQLDistinctAndPercentiles:
    """Spec: aggregations/distinct-and-percentiles — the ordered-set split's discrete pick, executed."""

    @pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_exact],
                             ids=lambda c: c.__name__)
    async def test_matrix(self, _mysql_dev2458_storage, check) -> None:
        await dev2458.run_check(check, storage=_mysql_dev2458_storage)


# ---------------------------------------------------------------------------
# Statistical aggregations (cross-dialect parity)
# ---------------------------------------------------------------------------


@pytest.mark.integration
class TestMySQLStatAggregations:
    """MySQL has native STDDEV_SAMP / STDDEV_POP / VAR_SAMP / VAR_POP.

    For VAR_SAMP / VAR_POP, MysqlDialect.build_stat_agg_1arg wraps the
    aggregation in ``exp.Anonymous`` to bypass sqlglot's misleading
    transpilation (VAR_SAMP → VARIANCE on MySQL is actually VAR_POP).

    For CORR / COVAR_*, MySQL has NO native function — MysqlDialect uses
    the variance-decomposition formula. These tests pin both the numeric
    correctness AND the SQL shape via dry_run.
    """

    async def test_stddev_samp_native_mysql(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "stddev_samp(orders.total)"}]})
        result = await mysql_env.execute(query=query)
        amounts = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        assert float(result.data[0]["orders.total_stddev_samp"]) == pytest.approx(
            statistics.stdev(amounts), rel=1e-9
        )

    async def test_stddev_pop_native_mysql(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "stddev_pop(orders.total)"}],
        })
        result = await mysql_env.execute(query=query)
        amounts = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        assert float(result.data[0]["orders.total_stddev_pop"]) == pytest.approx(
            statistics.pstdev(amounts), rel=1e-9
        )

    async def test_var_samp_uses_canonical_mysql_name(self, mysql_env: SlayerQueryEngine) -> None:
        """The MysqlDialect.build_stat_agg_1arg Anonymous wrap means the
        emitted SQL contains literal ``VAR_SAMP(``, not sqlglot's default
        ``VARIANCE``. Pin via dry_run."""
        query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "var_samp(orders.total)"}]})
        result = await mysql_env.execute(query=query)
        amounts = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        assert float(result.data[0]["orders.total_var_samp"]) == pytest.approx(
            statistics.variance(amounts), rel=1e-9
        )

        dry = await mysql_env.execute(query=query, dry_run=True)
        assert dry.sql is not None
        sql_lower = dry.sql.lower()
        assert "var_samp(" in sql_lower, (
            f"MySQL must emit canonical VAR_SAMP, not sqlglot's VARIANCE. Got:\n{dry.sql}"
        )

    async def test_var_pop_uses_canonical_mysql_name(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery(
            population="orders",
            metrics=[{"metric": "var_pop(orders.total)"}],
        )
        result = await mysql_env.execute(query=query)
        amounts = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        assert float(result.data[0]["orders.total_var_pop"]) == pytest.approx(
            statistics.pvariance(amounts), rel=1e-9
        )

        dry = await mysql_env.execute(query=query, dry_run=True)
        assert dry.sql is not None
        sql_lower = dry.sql.lower()
        assert "var_pop(" in sql_lower, (
            f"MySQL must emit canonical VAR_POP, not sqlglot's VARIANCE. Got:\n{dry.sql}"
        )

    async def test_corr_variance_decomposition_mysql(self, mysql_env: SlayerQueryEngine) -> None:
        """MySQL CORR is computed via the variance-decomposition formula
        (no native function). Pin both numeric correctness AND SQL shape."""
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "corr(orders.total, other=orders.customer_id)"}],
        })
        result = await mysql_env.execute(query=query)
        xs = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        ys = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
        expected = statistics.correlation(xs, ys)
        assert float(result.data[0]["orders.total_corr_other_customer_id"]) == pytest.approx(
            expected, rel=1e-9
        )

        # Variance-decomposition shape: the SQL should reference VAR_SAMP
        # multiple times (for x, y, x+y) and STDDEV_SAMP (for normalisation).
        dry = await mysql_env.execute(query=query, dry_run=True)
        assert dry.sql is not None
        sql_lower = dry.sql.lower()
        assert sql_lower.count("var_samp(") >= 3, (
            f"MySQL CORR should use variance-decomposition with VAR_SAMP. Got:\n{dry.sql}"
        )
        assert "stddev_samp(" in sql_lower, (
            f"MySQL CORR normalisation should use STDDEV_SAMP. Got:\n{dry.sql}"
        )

    async def test_covar_samp_variance_decomposition_mysql(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "covar_samp(orders.total, other=orders.customer_id)"}],
        })
        result = await mysql_env.execute(query=query)
        xs = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        ys = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
        n = len(xs)
        mx, my = sum(xs) / n, sum(ys) / n
        expected = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / (n - 1)
        assert float(
            result.data[0]["orders.total_covar_samp_other_customer_id"]
        ) == pytest.approx(expected, rel=1e-9)

        dry = await mysql_env.execute(query=query, dry_run=True)
        assert dry.sql is not None
        sql_lower = dry.sql.lower()
        assert sql_lower.count("var_samp(") >= 3, (
            f"MySQL COVAR_SAMP should use variance-decomposition. Got:\n{dry.sql}"
        )

    async def test_covar_pop_variance_decomposition_mysql(self, mysql_env: SlayerQueryEngine) -> None:
        query = SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "covar_pop(orders.total, other=orders.customer_id)"}],
        })
        result = await mysql_env.execute(query=query)
        xs = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
        ys = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
        n = len(xs)
        mx, my = sum(xs) / n, sum(ys) / n
        expected = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / n
        assert float(
            result.data[0]["orders.total_covar_pop_other_customer_id"]
        ) == pytest.approx(expected, rel=1e-9)

        dry = await mysql_env.execute(query=query, dry_run=True)
        assert dry.sql is not None
        sql_lower = dry.sql.lower()
        assert sql_lower.count("var_pop(") >= 3, (
            f"MySQL COVAR_POP should use variance-decomposition. Got:\n{dry.sql}"
        )

    async def test_windowed_covar_samp_and_corr_keep_sample_semantics(
        self, mysql_env: SlayerQueryEngine,
    ) -> None:
        """Trailing 90d windows (bucket end exclusive) over the six seeded orders."""
        query = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at",
                                           granularity=TimeGranularity.MONTH)],
            metrics=[
                QueryMetric(metric="covar_samp(orders.total, other=orders.customer_id, window='90d')", alias="cv"),
                QueryMetric(metric="corr(orders.total, other=orders.customer_id, window='90d')", alias="co"),
            ],
        )
        rows = [  # (amount, customer_id, created_at)
            (100.0, 1.0, date(2024, 1, 15)), (200.0, 1.0, date(2024, 1, 20)),
            (50.0, 2.0, date(2024, 2, 10)), (150.0, 2.0, date(2024, 2, 15)),
            (75.0, 3.0, date(2024, 3, 1)), (300.0, 3.0, date(2024, 3, 10)),
        ]
        month_ends = {"2024-01": date(2024, 2, 1), "2024-02": date(2024, 3, 1),
                      "2024-03": date(2024, 4, 1)}

        def members(month: str) -> tuple[list[float], list[float]]:
            end = month_ends[month]
            picked = [(x, y) for x, y, d in rows if end - timedelta(days=90) <= d < end]
            return [x for x, _ in picked], [y for _, y in picked]

        result = await mysql_env.execute(query=query)
        by_month = {str(r["orders.created_at"])[:7]: r for r in result.data}
        assert set(by_month) == set(month_ends)
        for month in month_ends:
            xs, ys = members(month)
            assert float(by_month[month]["cv"]) == pytest.approx(
                statistics.covariance(xs, ys), rel=1e-9, abs=1e-9,
            )
        for month in ("2024-02", "2024-03"):
            xs, ys = members(month)
            assert float(by_month[month]["co"]) == pytest.approx(
                statistics.correlation(xs, ys), rel=1e-9,
            )

        dry = await mysql_env.execute(query=query, dry_run=True)
        assert dry.sql is not None
        assert "VAR_SAMP(" in dry.sql, dry.sql
        assert "VARIANCE(" not in dry.sql.upper(), dry.sql


# ---------------------------------------------------------------------------
# log10 round-trip (MySQL has native log10)
# ---------------------------------------------------------------------------


@pytest.fixture
def mysql_log10_env(mysql_container):
    """Dedicated function-scoped env for the log10 round-trip test so its
    field-add doesn't leak into the module-scoped storage (would corrupt
    the shared dataset across sibling tests)."""
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE orders (
                    id INTEGER PRIMARY KEY,
                    amount DECIMAL(10,2) NOT NULL
                ) ENGINE=InnoDB
            """)
            cur.executemany(
                "INSERT INTO orders VALUES (%s, %s)",
                [(1, 100), (2, 200), (3, 300)],
            )
    finally:
        conn.close()

    tmpdir = tempfile.mkdtemp()
    storage = YAMLStorage(base_dir=tmpdir)
    run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
    run_sync(storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="testmysql",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="log_amount", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="MYSQL", expression="log10(amount)")]), datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )))
    yield SlayerQueryEngine(storage=storage)
    _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
async def test_log10_round_trip_mysql(mysql_log10_env: SlayerQueryEngine) -> None:
    """MySQL has native LOG10 (MysqlDialect.log10_native=True). The emitted
    SQL must preserve ``log10(...)`` rather than sqlglot's canonical
    ``LOG(10, ...)`` form."""

    result = await mysql_log10_env.execute(
        SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "max(orders.log_amount)"}]})
    )
    assert float(result.data[0]["orders.log_amount_max"]) == pytest.approx(
        _math.log10(300.0), rel=1e-9
    )

    dry = await mysql_log10_env.execute(
        SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "max(orders.log_amount)"}]}),
        dry_run=True,
    )
    assert dry.sql is not None
    sql_lower = dry.sql.lower()
    assert "log10(" in sql_lower, (
        f"Expected literal log10(...) in emitted SQL on MySQL, got:\n{dry.sql}"
    )
    assert "log(10," not in sql_lower.replace(" ", ""), (
        f"MySQL emitted SQL must not canonicalise log10 to LOG(10, ...):\n{dry.sql}"
    )


# ---------------------------------------------------------------------------
# Window-in-filter raises
# ---------------------------------------------------------------------------


@pytest.fixture
def planets_mysql_env(mysql_container):
    """Planets fixture (MySQL) with a DatasetField.sql containing ROW_NUMBER()."""
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE planets (
                    id INTEGER PRIMARY KEY,
                    name VARCHAR(255) NOT NULL,
                    mass DECIMAL(10, 4) NOT NULL
                ) ENGINE=InnoDB
            """)
            cur.executemany(
                "INSERT INTO planets VALUES (%s, %s, %s)",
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
    finally:
        conn.close()

    tmpdir = tempfile.mkdtemp()
    storage = YAMLStorage(base_dir=tmpdir)
    run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
    run_sync(storage.save_dataset(
        SlayerDataset(
            name="planets",
            source="planets",
            data_source="testmysql",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="mass", expression="mass", datatype=DataType.FLOAT),
                DatasetField(
                    name="rn",
                    expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="MYSQL", expression="row_number() over (order by mass desc)")]),
                    datatype=DataType.FLOAT,
                ),
            ], primary_key=['id'],
        )
    ))
    yield SlayerQueryEngine(storage=storage)
    _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
async def test_filter_on_windowed_column_mysql(planets_mysql_env) -> None:
    """A filter on a windowed field applies outside the materialised window."""
    engine = planets_mysql_env
    query = SlayerQuery(
        population="planets",
        dimensions=["planets.name"],
        filters=["planets.rn <= 3"],
    )
    result = await engine.execute(query)
    assert {r["planets.name"] for r in result.data} == {"Jupiter", "Saturn", "Neptune"}


# ---------------------------------------------------------------------------
# Cross-dataset derived DatasetField.sql
# ---------------------------------------------------------------------------


@pytest.fixture
def mysql_derived_chain_env(mysql_container):
    """A→B fixture with a derived field on B referenced by A (MySQL)."""
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE b_tbl (id INTEGER PRIMARY KEY, foo_raw DECIMAL(10,2)) ENGINE=InnoDB"
            )
            cur.execute(
                "CREATE TABLE a_tbl ("
                "id INTEGER PRIMARY KEY, bar DECIMAL(10,2), b_id INTEGER, raw_a DECIMAL(10,2)"
                ") ENGINE=InnoDB"
            )
            cur.executemany("INSERT INTO b_tbl VALUES (%s, %s)", [(1, 200), (2, 50)])
            cur.executemany(
                "INSERT INTO a_tbl VALUES (%s, %s, %s, %s)",
                [(10, 4, 1, 100), (11, 1, 2, 5)],
            )
    finally:
        conn.close()

    tmpdir = tempfile.mkdtemp()
    storage = YAMLStorage(base_dir=tmpdir)
    run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
    run_sync(storage.save_dataset(
        SlayerDataset(
            name="b_tbl",
            data_source="testmysql",
            source="b_tbl",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="foo_raw", expression="foo_raw", datatype=DataType.FLOAT),
                DatasetField(name="foo_normalized", expression="foo_raw / 100.0", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
    ))
    run_sync(storage.save_dataset(
        SlayerDataset(
            name="a_tbl",
            data_source="testmysql",
            source="a_tbl",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="bar", expression="bar", datatype=DataType.FLOAT),
                DatasetField(name="b_id", expression="b_id", datatype=DataType.FLOAT),
                DatasetField(name="raw_a", expression="raw_a", datatype=DataType.FLOAT),
                DatasetField(
                    name="ratio_using_derived",
                    expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="MYSQL", expression="a_tbl.bar / b_tbl.foo_normalized")]),
                    datatype=DataType.FLOAT,
                ),
            ], primary_key=['id'],
            relationships=[DatasetRelationship(to="b_tbl", from_columns=["b_id"], to_columns=["id"])],
        )
    ))
    yield SlayerQueryEngine(storage=storage)
    _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
async def test_integration_mysql_cross_model_derived_columnsql(
    mysql_derived_chain_env: SlayerQueryEngine,
) -> None:
    response = await mysql_derived_chain_env.execute(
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


# ---------------------------------------------------------------------------
# Dialect-aware Mode-A {var} escaping (MySQL is a Tier-1 backslash
# dialect: the naive '' quote-doubling mis-parses a
# backslash-bearing value; the hardened escaping must round-trip end-to-end).
# ---------------------------------------------------------------------------

# Distinct amounts per tricky status so a correct match is provable via the sum.
_MYSQL_ESC_ROWS = [
    (1, "a\\'b", 10.0),       # backslash + single quote — the naive-escape breakout
    (2, "plain", 20.0),
    (3, 'say "hi"', 30.0),    # embedded double quote (must NOT be escaped)
    (4, "back\\slash", 40.0), # lone backslash
]


@pytest.fixture(scope="module")
def _mysql_esc_storage(mysql_container, tmp_path_factory):
    """Per-module MySQL DB with an ``esc`` table of tricky-status rows + a dataset
    whose Mode-A filter carries a ``{v}`` placeholder."""
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE esc (
                        id INTEGER PRIMARY KEY,
                        status VARCHAR(255) NOT NULL,
                        amount DECIMAL(10,2) NOT NULL
                    ) ENGINE=InnoDB
                """)
                # Bound params — the driver stores each value literally,
                # independent of SLayer's own escaping.
                cur.executemany("INSERT INTO esc VALUES (%s, %s, %s)", _MYSQL_ESC_ROWS)
        finally:
            conn.close()

        tmpdir = str(tmp_path_factory.mktemp("mysql_esc"))
        storage = YAMLStorage(base_dir=tmpdir)
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        run_sync(storage.save_dataset(SlayerDataset(
            name="esc",
            source="esc",
            data_source="testmysql",
            # Mode-A dataset filter with a {var} placeholder (escape="sql").
            filters=["status = '{v}'"],
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.fixture
def mysql_esc_env(_mysql_esc_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_mysql_esc_storage)


@pytest.mark.integration
class TestMySQLModeAEscaping:
    @pytest.mark.parametrize(
        "value,expected",
        [
            ("a\\'b", 10.0),        # backslash + quote breakout is neutralised
            ('say "hi"', 30.0),     # double quote left intact
            ("back\\slash", 40.0),  # lone backslash doubled correctly
        ],
    )
    async def test_backslash_value_matches_only_its_row(
        self, mysql_esc_env: SlayerQueryEngine, value: str, expected: float
    ) -> None:
        resp = await mysql_esc_env.execute(SlayerQuery.model_validate({
            "population": "esc",
            "metrics": [{"metric": "sum(esc.amount)"}],
            "variables": {"v": value},
        }))
        assert resp.row_count == 1
        assert float(resp.data[0]["esc.amount_sum"]) == expected

    async def test_breakout_attempt_matches_nothing(
        self, mysql_esc_env: SlayerQueryEngine
    ) -> None:
        # A value engineered to break out of the literal via a trailing
        # backslash + injected predicate must stay inside the string and match
        # zero rows (not the whole table). Assert on the COUNT of matching rows
        # (unambiguous) rather than a zero aggregate (SUM over the empty set is
        # NULL on MySQL, 0 on ClickHouse — either way a weaker signal).
        resp = await mysql_esc_env.execute(SlayerQuery.model_validate({
            "population": "esc",
            "metrics": [{"metric": "count(esc.*)"}],
            "variables": {"v": "x\\' OR '1'='1"},
        }))
        assert int(resp.data[0]["esc._count"]) == 0


@pytest.mark.integration
class TestMySQLIngestComments:
    def test_table_and_column_comments_imported(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        orders = next(m for m in models if m.name == "orders")
        assert orders.description == "All orders"
        by_name = {c.name: c for c in orders.fields}
        assert by_name["amount"].description == "Order amount"
        assert by_name["id"].description is None

    def test_uncommented_table_has_no_description(self, mysql_ingest_env: tuple[list[SlayerDataset], DatasourceConfig, None]) -> None:
        models, _, _ = mysql_ingest_env
        regions = next(m for m in models if m.name == "regions")
        assert regions.description is None


# ---------------------------------------------------------------------------
# Mode-B date functions (the shared oracle matrix + spec scenarios)
# ---------------------------------------------------------------------------

_DATE_CASES = matrix_cases()


@pytest.fixture(scope="module")
def _mysql_dates_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in server_seed_statements("mysql", today=date.today()):
                    cur.execute(stmt)
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_dates")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        for model in all_datasets(data_source="testmysql"):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.fixture
def mysql_dates(_mysql_dates_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_mysql_dates_storage)


@pytest.mark.integration
class TestMySQLDateFunctions:
    @pytest.mark.parametrize("case", _DATE_CASES, ids=[c.case_id for c in _DATE_CASES])
    async def test_matrix(self, mysql_dates: SlayerQueryEngine, case: DateCase) -> None:
        assert_case((await mysql_dates.execute(matrix_query(case))).data, case)

    async def test_scenarios(self, mysql_dates: SlayerQueryEngine) -> None:
        await check_server_scenarios(mysql_dates)

    async def test_hourly_time_dimension_keeps_the_hour(self, mysql_dates: SlayerQueryEngine) -> None:
        resp = await mysql_dates.execute(SlayerQuery.model_validate({
            "population": "dt", "dimensions": ["dt.id"],
            "time_dimensions": [{"field": "dt.t1", "granularity": "hour"}],
        }))
        buckets = {int(r["dt.id"]): r["dt.t1"] for r in resp.data}
        assert str(buckets[1])[:19] == "2024-01-31 23:00:00"
        assert str(buckets[4])[:19] == "2024-06-02 10:00:00"


#: Six-digit fractions MySQL's ``div_precision_increment`` would cut to four.
_EPOCH_FRACTIONS = TableSpec(
    name="ep", columns=[("id", "INT"), ("ts", "TIMESTAMP")],
    rows=[(1, "1970-01-01 00:00:00.000001"), (2, "1970-01-01 00:00:00.123456")],
)


@pytest.fixture(scope="module")
def _mysql_epoch_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in server_table_statements(_EPOCH_FRACTIONS, backend="mysql"):
                    cur.execute(stmt)
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_epoch")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        run_sync(storage.save_dataset(SlayerDataset(name="ep", source="ep", data_source="testmysql", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="ts", datatype=DataType.DATETIME)], primary_key=['id'])))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
@pytest.mark.parametrize("shape", [
    {"distinct_dimension_values": False, "dimensions": ["ep.id", {"field": "date_part('epoch', ep.ts)", "alias": "v"}]},
    {"distinct_dimension_values": False,
     "dimensions": ["ep.id", {"field": "round(date_part('epoch', ep.ts), 6)", "alias": "v"}]},
    {"dimensions": ["ep.id"], "metrics": [{"metric": "max(date_part('epoch', ep.ts))", "alias": "v"}]},
], ids=["plain", "round", "max"])
async def test_epoch_keeps_a_six_digit_fraction_mysql(_mysql_epoch_storage, shape: dict[str, Any]) -> None:
    resp = await SlayerQueryEngine(storage=_mysql_epoch_storage).execute(SlayerQuery.model_validate({
        "population": "ep", **shape}))
    assert {int(r["ep.id"]): float(r["v"]) for r in resp.data} == {1: 0.000001, 2: 0.123456}


# ---------------------------------------------------------------------------
# Time spine and custom granularities
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _mysql_spine_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in server_statements("mysql"):
                    cur.execute(stmt)
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_spine")))
        base = _ds_config(mysql_container, db_name)
        for name, models in (("my", server_datasets(data_source="my")), ("my_ts", server_datasets_ts(data_source="my_ts"))):
            run_sync(storage.save_datasource(with_granularities(base, name=name)))
            for model in models:
                run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestMySQLTimeSpine:
    async def test_scenarios(self, _mysql_spine_storage) -> None:
        await check_all(SlayerQueryEngine(storage=_mysql_spine_storage), data_source="my", ts_data_source="my_ts")

    async def test_a_quarter_hour_year(self, _mysql_spine_storage) -> None:
        await check_quarter_hour_year(SlayerQueryEngine(storage=_mysql_spine_storage), data_source="my")

    async def test_a_spine_of_more_than_a_thousand_buckets(self, _mysql_spine_storage) -> None:
        start = date(2021, 1, 1)
        resp = await SlayerQueryEngine(storage=_mysql_spine_storage).execute(spine_query(
            metrics=[spine_metric("count(orders.id)", "n")], granularity="day",
            date_range=[start.isoformat(), (start + timedelta(days=1499)).isoformat()]), data_source="my")
        assert len(resp.data) == 1500


# ---------------------------------------------------------------------------
# One logical bucket type; a DATE meeting a TIMESTAMP reads as midnight
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _mysql_logical_types_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in logical_type_statements("mysql"):
                    cur.execute(stmt)
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_logical_types")))
        base = _ds_config(mysql_container, db_name)
        run_sync(storage.save_datasource(logical_type_granularities(base, name="my_lt")))
        for model in logical_type_datasets(data_source="my_lt"):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestMySQLLogicalTypes:
    async def test_bucket_matrix(self, _mysql_logical_types_storage) -> None:
        await check_bucket_matrix(SlayerQueryEngine(storage=_mysql_logical_types_storage), backend="mysql", data_source="my_lt")

    async def test_mixed_date_timestamp(self, _mysql_logical_types_storage) -> None:
        await check_mixed(SlayerQueryEngine(storage=_mysql_logical_types_storage), backend="mysql", data_source="my_lt")


@pytest.mark.integration
def test_every_mysql_alias_failure_is_quoted(mysql_container) -> None:
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE kw_probe (a INTEGER)")
            cur.execute("SELECT LOWER(WORD) FROM information_schema.KEYWORDS")
            words = keyword_universe(row[0] for row in cur.fetchall())

            def fails(sql: str) -> bool:
                try:
                    cur.execute(sql)
                    cur.fetchall()
                except pymysql.Error:
                    return True
                return False

            assert unquoted_alias_failures(
                dialect="mysql", words=words, table="kw_probe", column="a", fails=fails,
            ) == []
    finally:
        conn.close()
        _drop_module_db(mysql_container, db_name)


# ---------------------------------------------------------------------------
# Mode-B SQL grammar (spec: queries/expression-grammar, queries/casts, queries/positions)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _mysql_dev2101_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                dev2101_seed_server(cur, dialect="mysql")
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_dev2101")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        for model in dev2101_datasets(data_source="testmysql"):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestMySQLModeBGrammar:
    async def test_sql_forms(self, _mysql_dev2101_storage) -> None:
        await check_server_forms(SlayerQueryEngine(storage=_mysql_dev2101_storage))

    async def test_null_ordering(self, _mysql_dev2101_storage) -> None:
        await check_null_ordering(SlayerQueryEngine(storage=_mysql_dev2101_storage))

    async def test_try_cast(self, _mysql_dev2101_storage) -> None:
        await check_try_cast(SlayerQueryEngine(storage=_mysql_dev2101_storage))

    async def test_try_cast_integer_targets(self, _mysql_dev2101_storage) -> None:
        await check_try_cast_targets(SlayerQueryEngine(storage=_mysql_dev2101_storage), dataset="orders")

    async def test_author_casts(self, _mysql_dev2101_storage) -> None:
        await check_author_casts(SlayerQueryEngine(storage=_mysql_dev2101_storage), dataset="orders")
        await check_boolean_casts(SlayerQueryEngine(storage=_mysql_dev2101_storage), dataset="orders")

    async def test_filtered_aggregations(self, _mysql_dev2101_storage) -> None:
        await check_filtered_aggregations(SlayerQueryEngine(storage=_mysql_dev2101_storage))


# ---------------------------------------------------------------------------
# Portable Mode-B library (spec: queries/scalar-functions, regex, json, mixed-type-coercion, string-matching)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _mysql_dev2120_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in dev2120_table_statements(LIB, dialect="mysql"):
                    cur.execute(stmt)
                cur.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, payload JSON)")
                cur.executemany("INSERT INTO docs VALUES (%s, %s)", DOCS_ROWS)
        finally:
            conn.close()
        ds = _ds_config(mysql_container, db_name)
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_dev2120")))
        run_sync(storage.save_datasource(ds))
        run_sync(storage.save_dataset(lib_dataset(data_source="testmysql")))
        for model in run_sync(_ingest(ds, include_tables=["docs"])):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestMySQLPortableLibrary:
    async def test_library(self, _mysql_dev2120_storage, flavour: Flavour) -> None:
        await check_library(SlayerQueryEngine(storage=_mysql_dev2120_storage), gated=REFUSED_FUNCTIONS[flavour.ds_type],
                            refusal=flavour.database_name)

    async def test_native_json_column(self, _mysql_dev2120_storage) -> None:
        await check_native_json(SlayerQueryEngine(storage=_mysql_dev2120_storage))

    async def test_comparisons_follow_the_column_collation(self, _mysql_dev2120_storage) -> None:
        engine = SlayerQueryEngine(storage=_mysql_dev2120_storage)
        for filt, expected in (("lib.word = 'ada'", {3, 4}), ("lib.word IN ('paid')", {1, 2}), ("lib.word LIKE 'ada%'", {3, 4})):
            resp = await engine.execute(lib_query(filters=[filt]))
            assert {int(r["lib.id"]) for r in resp.data} == expected, (filt, resp.sql)

    async def test_the_space_class_matches_form_feed_and_vertical_tab(self, _mysql_dev2120_storage) -> None:
        """``\\s`` matches a form feed and a vertical tab, never the letters ``f`` and ``v``."""
        subjects = {"ff": "paid\x0clate", "vt": "paid\x0blate", "f": "paidflate", "v": "paidvlate", "sp": "paid late"}
        resp = await SlayerQueryEngine(storage=_mysql_dev2120_storage).execute(SlayerQuery.model_validate({
            "population": "lib", "filters": ["lib.id = 1"],
            "dimensions": [{"field": f"regexp_like('{s}', 'paid\\slate')", "alias": k} for k, s in subjects.items()]}))
        (row,) = resp.data
        assert {k: bool(row[k]) for k in subjects} == {"ff": True, "vt": True, "f": False, "v": False, "sp": True}, \
            resp.sql


# ---------------------------------------------------------------------------
# Window functions (spec: queries/window-functions › Every database runs the required windows or refuses
# with a typed error; NULL sorts as the largest value in a window's ordering)
# ---------------------------------------------------------------------------

_RANGE_OFFSET = "SUM(scores.score) OVER (ORDER BY scores.score{nulls} RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)"


@pytest.fixture(scope="module")
def _mysql_windows_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in window_statements("mysql"):
                    cur.execute(stmt)
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_windows")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        for model in window_datasets(data_source="testmysql"):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.fixture
def mysql_windows(_mysql_windows_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_mysql_windows_storage)


@pytest.mark.integration
class TestMySQLWindows:
    @pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
    async def test_the_matrix(self, mysql_windows: SlayerQueryEngine, case: WindowCase) -> None:
        await check_case(mysql_windows, case)

    async def test_a_placement_the_database_cannot_give_is_refused(
        self, mysql_windows: SlayerQueryEngine, flavour: Flavour,
    ) -> None:
        await assert_typed_refusal(mysql_windows, "scores", _RANGE_OFFSET.format(nulls=""), r"scores\.score",
                                   flavour.database_name)

    async def test_a_stated_placement_the_database_can_give_runs(self, mysql_windows: SlayerQueryEngine) -> None:
        got = await window_values(mysql_windows, "scores", _RANGE_OFFSET.format(nulls=" NULLS FIRST"))
        assert {k: None if v is None else float(v) for k, v in got.items()} == {1: 10.0, 2: None, 3: 5.0}


@pytest.fixture
def mysql_probe_ds(mysql_container):
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "CREATE TABLE flags (b BOOL, t TINYINT, b1 BIT(1), b8 BIT(8), n INT, d DECIMAL(10,2)) ENGINE=InnoDB"
            )
    finally:
        conn.close()
    yield _ds_config(mysql_container, db_name)
    _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
async def test_typed_probe_boolean_and_tiny_integers(mysql_probe_ds: DatasourceConfig) -> None:
    client = SlayerSQLClient(datasource=mysql_probe_ds)
    try:
        types = await client.get_result_column_types("SELECT b, t, b1, b8, n, d FROM flags")
    finally:
        await client.aclose()
        client.close()
    assert {name: column.type for name, column in types.items()} == {
        "b": DataType.BOOLEAN, "t": DataType.INTEGER, "b1": DataType.BOOLEAN, "b8": DataType.STRING,
        "n": DataType.INTEGER, "d": DataType.FLOAT,
    }
    assert all(column.db_type for column in types.values())


# ---------------------------------------------------------------------------
# One driver per client
# ---------------------------------------------------------------------------

_FLAG_TYPES = {
    "b": DataType.BOOLEAN, "t": DataType.INTEGER, "b1": DataType.BOOLEAN, "b8": DataType.STRING,
    "n": DataType.INTEGER, "d": DataType.FLOAT,
}


def _aiomysql(ds: DatasourceConfig) -> DatasourceConfig:
    url = make_url(ds.get_connection_string()).set(drivername="mysql+aiomysql")
    return DatasourceConfig(name=ds.name, type=ds.type, connection_string=url.render_as_string(hide_password=False))


def _refuse(what: str) -> Any:
    def _refused(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError(f"{what} built")

    return _refused


async def _every_operation(client: SlayerSQLClient) -> tuple[list[str], dict[str, DataType], list[dict[str, Any]]]:
    await client.ping()
    columns = [c.name for c in await client.reflect_columns(TableLocation(name="flags"))]
    types = await client.get_result_column_types("SELECT b, t, b1, b8, n, d FROM flags")
    rows = (await client.execute("SELECT COUNT(*) AS n FROM flags")).rows
    return columns, {name: column.type for name, column in types.items()}, rows


@pytest.mark.integration
async def test_default_pymysql_builds_no_async_engine(
    mysql_probe_ds: DatasourceConfig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(client_module, "create_async_engine", _refuse("async engine"))
    client = SlayerSQLClient(datasource=mysql_probe_ds)
    try:
        columns, types, rows = await _every_operation(client)
    finally:
        await client.aclose()
        client.close()
    assert columns == ["b", "t", "b1", "b8", "n", "d"]
    assert types == _FLAG_TYPES
    assert rows == [{"n": 0}]


@pytest.mark.integration
async def test_aiomysql_url_serves_every_operation(
    mysql_probe_ds: DatasourceConfig, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(engine_factory, "get_engine", _refuse("factory engine"))
    client = SlayerSQLClient(datasource=_aiomysql(mysql_probe_ds))
    try:
        columns, types, rows = await _every_operation(client)
    finally:
        await client.aclose()
        client.close()
    assert columns == ["b", "t", "b1", "b8", "n", "d"]
    assert types == _FLAG_TYPES
    assert rows == [{"n": 0}]


@pytest.mark.integration
@pytest.mark.filterwarnings("error::ResourceWarning", "error::pytest.PytestUnraisableExceptionWarning")
async def test_aiomysql_sync_bridge_after_async_use(mysql_probe_ds: DatasourceConfig, tmp_path) -> None:
    engine = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "store")))
    client = engine.client_for(_aiomysql(mysql_probe_ds))
    try:
        first = await client.execute("SELECT 1 AS x")
        bridged = engine.run_sync(client.execute("SELECT 1 AS x"))
        after = await client.execute("SELECT 1 AS x")
    finally:
        await engine.aclose()
        engine.close()
    assert first.rows == bridged.rows == after.rows == [{"x": 1}]


# ---------------------------------------------------------------------------
# A warm statement costs one request
# ---------------------------------------------------------------------------


@pytest.fixture
def mysql_general_log(mysql_container):
    """The server's general query log, on for the test; reads one connection's requests."""
    conn = _admin_connect(mysql_container)
    with conn.cursor() as cur:
        cur.execute("SET GLOBAL log_output = 'TABLE'")
        cur.execute("SET GLOBAL general_log = 'ON'")

    def _requests(connection_id: int) -> list[str]:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT command_type, CONVERT(argument USING utf8mb4) FROM mysql.general_log WHERE thread_id = %s",
                (connection_id,),
            )
            return [f"{kind}: {argument}" for kind, argument in cur.fetchall()]

    try:
        yield _requests
    finally:
        with conn.cursor() as cur:
            cur.execute("SET GLOBAL general_log = 'OFF'")
        conn.close()


@pytest.fixture
def mysql_pings(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Every driver-level ``COM_PING`` (the general log does not record pings)."""
    pings: list[str] = []

    def _spy(cls: type) -> None:
        real = cls.ping

        # The drivers' own signature: SQLAlchemy reads it to pick its call form.
        def _ping(self: Any, reconnect: bool = True) -> Any:
            pings.append(cls.__module__)
            return real(self, reconnect)

        monkeypatch.setattr(cls, "ping", _ping)

    _spy(pymysql.connections.Connection)
    _spy(aiomysql.Connection)
    return pings


@pytest.mark.integration
@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize("driver", ["pymysql", "aiomysql"])
def test_warm_statement_costs_one_request(
    mysql_probe_ds: DatasourceConfig, mysql_general_log, mysql_pings: list[str], driver: str, path: str,
) -> None:
    ds = _aiomysql(mysql_probe_ds) if driver == "aiomysql" else mysql_probe_ds
    rows = run_three(
        SlayerSQLClient(datasource=ds), path=path,
        sql=lambda marker: f"SELECT CONNECTION_ID() AS cid, '{marker}' AS m",
    )
    assert_one_request_each(mysql_general_log(rows[0][0]["cid"]))
    assert mysql_pings == []


# ---------------------------------------------------------------------------
# Read-only sessions (MySQL and MariaDB)
# ---------------------------------------------------------------------------

_RO_ERROR = "(?i)read only transaction"

_SESSION_TIMEOUT = {"mysql": "SELECT @@SESSION.max_execution_time AS t", "mariadb": "SELECT @@SESSION.max_statement_time AS t"}

_TIMEOUT_SET = {"mysql": 7000, "mariadb": 7}


@pytest.fixture(scope="session")
def mariadb_container() -> Iterator[Server]:
    """Session-scoped MariaDB 11 container."""
    with server_container(MARIADB_LEG) as c:
        yield Server(container=c, flavour=MARIADB_LEG)


@pytest.fixture(params=["mysql", "mariadb"])
def read_only_ds(request: pytest.FixtureRequest):
    """A seeded datasource of each type, reached through pymysql."""
    container = request.getfixturevalue(f"{request.param}_container")
    db_name = _create_module_db(container)
    conn = _admin_connect(container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE t (x INT)")
            cur.execute("INSERT INTO t VALUES (1)")
    finally:
        conn.close()
    yield _ds_config(container, db_name)
    _drop_module_db(container, db_name)


@pytest.mark.integration
@pytest.mark.parametrize("after_reconnect", [False, True])
def test_a_write_through_the_sync_engine_fails(read_only_ds: DatasourceConfig, after_reconnect: bool) -> None:
    engine = engine_factory.get_engine(read_only_ds)
    if after_reconnect:
        with engine.connect() as conn:
            conn.invalidate()
    with engine.connect() as conn:
        with pytest.raises(DBAPIError, match=_RO_ERROR):
            conn.exec_driver_sql("INSERT INTO t VALUES (2)")


@pytest.mark.integration
async def test_a_write_through_the_async_engine_fails(read_only_ds: DatasourceConfig) -> None:
    client = SlayerSQLClient(datasource=_aiomysql(read_only_ds).model_copy(update={"type": read_only_ds.type}))
    try:
        async with client._get_async_engine().connect() as conn:
            with pytest.raises(DBAPIError, match=_RO_ERROR):
                await conn.exec_driver_sql("INSERT INTO t VALUES (2)")
    finally:
        await client.aclose()
        client.close()


@pytest.mark.integration
@pytest.mark.parametrize("path", PATHS)
def test_queries_keep_their_timeout_on_a_read_only_session(read_only_ds: DatasourceConfig, path: str) -> None:
    ds_type = read_only_ds.type or "mysql"
    client = SlayerSQLClient(datasource=read_only_ds)
    sql = _SESSION_TIMEOUT[ds_type]
    try:
        if path == "async":
            async def _go() -> list[dict[str, Any]]:
                try:
                    await client.execute("SELECT x FROM t", timeout_seconds=7)
                    return (await client.execute(sql, timeout_seconds=7)).rows
                finally:
                    await client.aclose()

            rows = run_sync(_go())
        else:
            client.execute_sync("SELECT x FROM t", timeout_seconds=7)
            rows = client.execute_sync(sql, timeout_seconds=7).rows
    finally:
        client.close()
    assert [float(r["t"]) for r in rows] == [_TIMEOUT_SET[ds_type]]


# ---------------------------------------------------------------------------
# Time zones (spec: queries/time-zones › Executed per dialect; MySQL without time-zone tables)
# ---------------------------------------------------------------------------

_TZ_SESSION = "--default-time-zone=+05:30"
_TZ_MARKER = "tz_marker_total"


@pytest.fixture(scope="module")
def mysql_tz_container(flavour: Flavour) -> Iterator[Server]:
    """A server with time-zone tables and a +05:30 session zone."""
    with server_container(flavour, command=_TZ_SESSION) as c:
        yield Server(container=c, flavour=flavour)


@pytest.fixture(scope="module")
def mysql_no_tz_container(flavour: Flavour) -> Iterator[Server]:
    """A server without time-zone tables."""
    with server_container(flavour, command=_TZ_SESSION, skip_tz_tables=True) as c:
        yield Server(container=c, flavour=flavour)


def _seed_tz_db(container) -> str:
    db_name = _create_module_db(container)
    conn = _admin_connect(container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute("SET time_zone = '+00:00'")  # TIMESTAMP rows hold the UTC instants of ordered_at
            cur.execute(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, amount DOUBLE, ordered_at DATETIME, "
                "paid_at TIMESTAMP NULL, local_slot DATETIME, order_day DATE, created_raw DATETIME)"
            )
            cur.executemany(
                "INSERT INTO orders VALUES (%s, %s, %s, %s, %s, %s, %s)",
                [(i, a, ts, ts, slot, d, ts) for i, (a, ts, slot, d) in TZ_ROWS.items()],
            )
            cur.execute("CREATE TABLE marks (marked_at DATETIME PRIMARY KEY, label VARCHAR(32))")
            cur.executemany("INSERT INTO marks VALUES (%s, %s)", list(TZ_MARKS.items()))
            cur.execute("SET GLOBAL log_output = 'TABLE'")
            cur.execute("SET GLOBAL general_log = 'ON'")
    finally:
        conn.close()
    return db_name


def _probe_count(container) -> int:
    conn = _admin_connect(container)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM mysql.general_log WHERE command_type = 'Query' "
                "AND argument LIKE %s AND argument NOT LIKE %s",
                ("%CONVERT_TZ('2000-01-01 00:00:00', '+00:00'%", "%general_log%"),
            )
            row = cur.fetchone()
            assert row is not None
            return int(row[0])
    finally:
        conn.close()


def _data_statements(container) -> int:
    conn = _admin_connect(container)
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM mysql.general_log WHERE command_type = 'Query' "
                "AND argument LIKE %s AND argument NOT LIKE %s",
                (f"%{_TZ_MARKER}%", "%general_log%"),
            )
            row = cur.fetchone()
            assert row is not None
            return int(row[0])
    finally:
        conn.close()


def _tz_storage(container, db_name: str, base_dir: str) -> YAMLStorage:
    storage = YAMLStorage(base_dir=base_dir)
    ds = DatasourceConfig.model_validate({**_ds_config(container, db_name).model_dump(), "name": TZ_DS, "time_zone": "UTC"})
    run_sync(storage.save_datasource(ds))
    run_sync(storage.save_dataset(tz_orders_dataset()))
    run_sync(storage.save_dataset(orders_naive_instant_dataset()))
    run_sync(storage.save_dataset(tz_marks_dataset()))
    return storage


@pytest.fixture
def mysql_tz_env(mysql_tz_container, tmp_path) -> Iterator[SlayerQueryEngine]:
    db_name = _seed_tz_db(mysql_tz_container)
    try:
        yield SlayerQueryEngine(storage=_tz_storage(mysql_tz_container, db_name, str(tmp_path / "store")))
    finally:
        _drop_module_db(mysql_tz_container, db_name)


@pytest.fixture
def mysql_no_tz_env(mysql_no_tz_container, tmp_path) -> Iterator[SlayerQueryEngine]:
    db_name = _seed_tz_db(mysql_no_tz_container)
    try:
        yield SlayerQueryEngine(storage=_tz_storage(mysql_no_tz_container, db_name, str(tmp_path / "store")))
    finally:
        _drop_module_db(mysql_no_tz_container, db_name)


def _local_day_query(field: str, *, zone: str = TZ_NY) -> SlayerQuery:
    return SlayerQuery.model_validate({
        "population": "orders", "time_zone": zone, "metrics": [{"metric": "sum(orders.amount)", "alias": _TZ_MARKER}],
        "time_dimensions": [{"field": f"orders.{field}", "granularity": "day"}],
    })


@pytest.mark.integration
class TestMySQLTimeZones:
    @pytest.mark.parametrize("field", ["ordered_at", "paid_at"])
    async def test_local_day_under_a_non_utc_session(self, mysql_tz_env: SlayerQueryEngine, field: str) -> None:
        resp = await mysql_tz_env.execute(_local_day_query(field))
        got = {tz_day(r[f"orders.{field}"]): float(r[_TZ_MARKER]) for r in resp.data}
        assert got == {tz_local(i, TZ_NY).date(): tz_amount(i) for i in TZ_ROWS}, resp.sql

    async def test_the_zone_probe_runs_once_per_engine(self, mysql_tz_env: SlayerQueryEngine, mysql_tz_container) -> None:
        before = _probe_count(mysql_tz_container)
        await mysql_tz_env.execute(_local_day_query("ordered_at"))
        await mysql_tz_env.execute(_local_day_query("paid_at"))
        assert _probe_count(mysql_tz_container) - before == 2  # New York and the datasource's UTC

    async def test_concurrent_statements_share_the_probe(self, mysql_tz_env: SlayerQueryEngine, mysql_tz_container) -> None:
        before = _probe_count(mysql_tz_container)
        await asyncio.gather(*(mysql_tz_env.execute(_local_day_query("ordered_at")) for _ in range(4)))
        assert _probe_count(mysql_tz_container) - before == 2  # New York and the datasource's UTC

    async def test_each_zone_probes_once(self, mysql_tz_env: SlayerQueryEngine, mysql_tz_container) -> None:
        before = _probe_count(mysql_tz_container)
        for zone in (TZ_NY, TZ_TOKYO, TZ_NY, TZ_TOKYO):
            await mysql_tz_env.execute(_local_day_query("ordered_at", zone=zone))
        assert _probe_count(mysql_tz_container) - before == 3  # New York, Tokyo and the datasource's UTC

    async def test_instant_typing_changes_nothing_without_a_zone(self, mysql_tz_env: SlayerQueryEngine) -> None:
        for zoned, naive in zip(instant_typing_queries("orders"), instant_typing_queries("orders_naive")):
            got, want = await mysql_tz_env.execute(zoned), await mysql_tz_env.execute(naive)
            assert row_values(got) == row_values(want), got.sql

    async def test_missing_time_zone_tables_fail_before_the_statement(
        self, mysql_no_tz_env: SlayerQueryEngine, mysql_no_tz_container,
    ) -> None:
        probes, data = _probe_count(mysql_no_tz_container), _data_statements(mysql_no_tz_container)
        query = _local_day_query("ordered_at")
        for _ in range(2):
            with pytest.raises(core_errors.TimeZoneError) as info:
                await mysql_no_tz_env.execute(query)
            message = str(info.value)
            assert TZ_NY in message, message
            assert "time zone tables" in message.lower().replace("-", " "), message
        assert _probe_count(mysql_no_tz_container) - probes == 1
        assert _data_statements(mysql_no_tz_container) == data

    async def test_a_zoned_query_converting_nothing_needs_no_zone_tables(
        self, mysql_no_tz_env: SlayerQueryEngine, mysql_no_tz_container,
    ) -> None:
        probes = _probe_count(mysql_no_tz_container)
        resp = await mysql_no_tz_env.execute(SlayerQuery.model_validate({
            "population": "orders", "time_zone": TZ_NY, "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}],
        }))
        assert float(resp.data[0]["s"]) == sum(tz_amount(i) for i in TZ_ROWS), resp.sql
        assert _probe_count(mysql_no_tz_container) == probes


# ---------------------------------------------------------------------------
# Time of day (spec: queries/time-of-day): the driver returns a duration, and ``TIME`` also holds durations
# ---------------------------------------------------------------------------

@pytest.fixture(params=["mysql", "mariadb"])
def shifts_env(request: pytest.FixtureRequest) -> Iterator[SlayerQueryEngine]:
    container = request.getfixturevalue(f"{request.param}_container")
    db_name = _create_module_db(container)
    conn = _admin_connect(container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            for table in ("shifts", "long_shifts"):
                cur.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, starts_at TIME(6), label VARCHAR(20))")
            cur.execute("INSERT INTO shifts VALUES (1, '09:30:00', 'a'), (2, '17:00:00.25', 'b'), (3, NULL, 'c')")
            cur.execute("INSERT INTO long_shifts VALUES (1, '25:00:00', 'x'), (2, '-01:30:00', 'y')")
    finally:
        conn.close()
    datasource = _ds_config(container, db_name)
    storage = YAMLStorage(base_dir=tempfile.mkdtemp())
    run_sync(storage.save_datasource(datasource))
    for table in ("shifts", "long_shifts"):
        run_sync(storage.save_dataset(SlayerDataset(name=table, source=table, data_source="testmysql", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="starts_at", datatype=DataType.TIME),
            DatasetField(name="label", datatype=DataType.STRING)], primary_key=['id'])))
    yield SlayerQueryEngine(storage=storage)
    _drop_module_db(container, db_name)


def _shift_query(**fields: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "shifts", **fields})


async def _shift_value(engine: SlayerQueryEngine, expression: str) -> Any:
    resp = await engine.execute(_shift_query(dimensions=[{"field": expression, "alias": "v"}], filters=["shifts.id = 1"]))
    assert len(resp.data) == 1, resp.sql
    return resp.data[0]["v"]


@pytest.mark.integration
class TestTimeOfDay:
    async def test_a_time_column_is_a_time_of_day(self, shifts_env: SlayerQueryEngine) -> None:
        rows = await shifts_env.execute(_shift_query(dimensions=["shifts.id", "shifts.starts_at"]))
        ends = await shifts_env.execute(_shift_query(metrics=[{"metric": "min(shifts.starts_at)", "alias": "lo"},
                                                              {"metric": "max(shifts.starts_at)", "alias": "hi"}]))
        late = await shifts_env.execute(_shift_query(dimensions=["shifts.id"], filters=["shifts.starts_at >= '12:00'"]))
        got = {int(r["shifts.id"]): r["shifts.starts_at"] for r in rows.data}
        assert got == {1: time(9, 30), 2: time(17, 0, 0, 250000), 3: None}
        assert all(v is None or type(v) is time for v in got.values()), got
        assert ends.data == [{"lo": time(9, 30), "hi": time(17, 0, 0, 250000)}], ends.sql
        assert [int(r["shifts.id"]) for r in late.data] == [2]

    @pytest.mark.parametrize(("expression", "expected"), [
        ("TIME '10:30:00'", time(10, 30)), ("TIME '10:30:00.123456'", time(10, 30, 0, 123456)),
        ("CAST('10:30:00' AS TIME)", time(10, 30)), ("TRY_CAST('10:30:00' AS TIME)", time(10, 30)),
        ("CAST(TIMESTAMP '2024-01-15 10:30:45' AS TIME)", time(10, 30, 45)),
        ("TRY_CAST('25:00:00' AS TIME)", None), ("TRY_CAST('-01:00:00' AS TIME)", None),
        ("TRY_CAST('bogus' AS TIME)", None),
        ("TRY_CAST('10:30:00junk' AS TIME)", None), ("TRY_CAST('10:30:' AS TIME)", None),
        ("TRY_CAST('1a:30' AS TIME)", None), ("TRY_CAST('10:30' AS TIME)", time(10, 30)),
        ("TRY_CAST('10:30:45.5' AS TIME)", time(10, 30, 45, 500000)),
        ("date_part('hour', shifts.starts_at)", 9), ("EXTRACT(MINUTE FROM shifts.starts_at)", 30),
        ("SECOND(TIME '10:30:45')", 45), ("CAST(shifts.starts_at AS VARCHAR)", "09:30:00"),
        ("CAST(TIME '10:30:00.5' AS VARCHAR)", "10:30:00.5"),
    ])
    async def test_a_construct(self, shifts_env: SlayerQueryEngine, expression: str, expected: Any) -> None:
        got = await _shift_value(shifts_env, expression)
        if isinstance(expected, int):
            assert int(got) == expected
            return
        assert type(got) is type(expected), (got, expected)
        assert got == expected

    async def test_the_clock(self, shifts_env: SlayerQueryEngine) -> None:
        resp = await shifts_env.execute(_shift_query(
            dimensions=[{"field": "CURRENT_TIME", "alias": "ct"}, {"field": "current_time()", "alias": "fn"}]))
        [row] = resp.data
        assert type(row["ct"]) is time, row
        assert row["ct"] == row["fn"], row

    @pytest.mark.parametrize(("row", "stored"), [(1, "25:00:00"), (2, "-01:30:00")])
    async def test_a_stored_duration_fails_the_query(self, shifts_env: SlayerQueryEngine, row: int, stored: str) -> None:
        query = SlayerQuery.model_validate({
            "population": "long_shifts", "dimensions": ["long_shifts.starts_at"],
            "filters": [f"long_shifts.id = {row}"]})
        with pytest.raises(core_errors.SlayerError) as info:
            await shifts_env.execute(query)
        assert "long_shifts.starts_at" in str(info.value)
        assert stored in str(info.value)

    async def test_time_columns_ingest_as_time(self, shifts_env: SlayerQueryEngine) -> None:
        datasource = await shifts_env.storage.get_datasource("testmysql")
        assert datasource is not None
        datasets = await _ingest(datasource, include_tables=["shifts"])
        assert {f.name: f.datatype for f in datasets[0].fields}["starts_at"] is DataType.TIME


# ---------------------------------------------------------------------------
# A database whose name holds a dot (spec: database/client-contract, models/table-names)
# ---------------------------------------------------------------------------

_DOTTED_DDL = [
    "CREATE DATABASE `sales.v1`",
    "CREATE TABLE `sales.v1`.customers (id INT PRIMARY KEY, name VARCHAR(20))",
    "CREATE TABLE `sales.v1`.orders (id INT PRIMARY KEY, customer_id INT, code VARCHAR(20) UNIQUE, amount INT, "
    f"FOREIGN KEY (customer_id) REFERENCES `sales.v1`.customers(id)) COMMENT='{TABLE_COMMENT}'",
    "INSERT INTO `sales.v1`.customers VALUES (1, 'a'), (2, 'b')",
    "INSERT INTO `sales.v1`.orders VALUES (1, 1, 'x', 10), (2, 2, 'y', 20)",
    "CREATE VIEW `sales.v1`.orders_v AS SELECT * FROM `sales.v1`.orders",
]
_DOTTED_USER = "dotted"


def _run_admin(mysql_container, statements: list[str]) -> None:
    conn = _admin_connect(mysql_container)
    try:
        with conn.cursor() as cur:
            for statement in statements:
                cur.execute(statement)
    finally:
        conn.close()


@pytest.fixture(scope="module")
def dotted_ds(mysql_container) -> Iterator[DatasourceConfig]:
    # Its own user sees only its database and ``sales.v1``: ``--all-schemas`` must not sweep other suites' databases.
    db_name = _create_module_db(mysql_container)
    _run_admin(mysql_container, [
        *_DOTTED_DDL,
        f"CREATE USER '{_DOTTED_USER}'@'%' IDENTIFIED BY '{_DOTTED_USER}'",
        f"GRANT ALL PRIVILEGES ON `{db_name}`.* TO '{_DOTTED_USER}'@'%'",
        f"GRANT ALL PRIVILEGES ON `sales.v1`.* TO '{_DOTTED_USER}'@'%'",
    ])
    try:
        yield _ds_config(mysql_container, db_name).model_copy(
            update={"username": _DOTTED_USER, "password": _DOTTED_USER})
    finally:
        _drop_module_db(mysql_container, db_name)
        _run_admin(mysql_container, ["DROP DATABASE IF EXISTS `sales.v1`", f"DROP USER IF EXISTS '{_DOTTED_USER}'@'%'"])


@pytest.mark.integration
class TestMySQLDottedSchema(DottedSchemaChecks):
    seed = Seed()


# ---------------------------------------------------------------------------
# The server's own schemas (spec: models/ingest-scope)
# ---------------------------------------------------------------------------

_MYSQL_OWN = {"mysql", "sys", "information_schema", "performance_schema"}


@pytest.fixture
def root_with_upper_sys(mysql_container) -> Iterator[DatasourceConfig]:
    """A root datasource on a server holding a user database ``SYS`` beside the system ``sys``."""
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container)
    try:
        with conn.cursor() as cur:
            cur.execute("CREATE DATABASE `SYS`")
            cur.execute("CREATE TABLE `SYS`.t_upper (id INT)")
    finally:
        conn.close()
    try:
        yield _ds_config(mysql_container, db_name).model_copy(update={"username": "root", "password": "root"})
    finally:
        _drop_module_db(mysql_container, db_name)
        conn = _admin_connect(mysql_container)
        try:
            with conn.cursor() as cur:
                cur.execute("DROP DATABASE IF EXISTS `SYS`")
        finally:
            conn.close()


async def _mysql_scope(ds: DatasourceConfig, *, requested: list[str] | None = None,
                       all_schemas: bool = False) -> IngestScope:
    client = SlayerSQLClient(datasource=ds)
    try:
        return await resolve_ingest_scope(client=client, requested=requested, all_schemas=all_schemas,
                                          datasource_schema=None)
    finally:
        await client.aclose()
        client.close()


@pytest.mark.integration
class TestMySQLSystemSchemas:
    async def test_all_schemas_keeps_a_user_database_differing_in_case(
        self, root_with_upper_sys: DatasourceConfig,
    ) -> None:
        """Spec: models/ingest-scope › A MySQL user database differing in case from a system one is ingested."""
        scope = await _mysql_scope(root_with_upper_sys, all_schemas=True)
        in_scope = {str(ref.location.name) for ref in scope.schemas if ref.location is not None}
        assert {"SYS", root_with_upper_sys.database} <= in_scope
        assert not in_scope & _MYSQL_OWN
        client = SlayerSQLClient(datasource=root_with_upper_sys)
        try:
            report = await ingestion.ingest_datasource_report_async(root_with_upper_sys, client=client, schemas=["SYS"])
        finally:
            await client.aclose()
            client.close()
        assert [d.source_table() for d in report.datasets] == ["SYS.t_upper"]

    @pytest.mark.parametrize("requested", ["INFORMATION_SCHEMA", "PERFORMANCE_SCHEMA"])
    async def test_a_system_schema_is_skipped_in_any_case(
        self, root_with_upper_sys: DatasourceConfig, requested: str,
    ) -> None:
        """Spec: models/ingest-scope › A MySQL system schema is skipped in any case."""
        scope = await _mysql_scope(root_with_upper_sys, requested=[requested])
        assert scope.schemas == []
        assert [s.token for s in scope.skipped] == [requested]


# ---------------------------------------------------------------------------
# Names compare by the server's lower_case_table_names (spec: models/table-names, models/schema-drift)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="session")
def mysql_ci_container(flavour: Flavour) -> Iterator[Server]:
    """A server initialised with ``lower_case_table_names=1`` (fixed at initialisation)."""
    with server_container(flavour, command="--lower-case-table-names=1") as c:
        yield Server(container=c, flavour=flavour)


def _shop_orders(sql_table: str, *, name: str = "orders") -> SlayerDataset:
    return SlayerDataset(name=name, source=ossie_spelling(sql_table, read="mysql"), data_source="testmysql", fields=[
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
        DatasetField(name="amount", expression="amount", datatype=DataType.INTEGER),
    ])


@contextlib.contextmanager
def _root_with(container, statements: list[str], *, drop: list[str]) -> Generator[DatasourceConfig]:
    """A root datasource on a fresh database of ``container``, after running ``statements``."""
    db_name = _create_module_db(container)
    try:
        _run_admin(container, statements)
        yield _ds_config(container, db_name).model_copy(update={"username": "root", "password": "root"})
    finally:
        _drop_module_db(container, db_name)
        _run_admin(container, [f"DROP DATABASE IF EXISTS `{d}`" for d in drop])


@pytest.fixture
def ci_shop(mysql_ci_container) -> Iterator[DatasourceConfig]:
    """``lower_case_table_names=1``: database ``Shop`` (stored ``shop``) holding ``Orders`` (stored ``orders``)."""
    with _root_with(mysql_ci_container, ["CREATE DATABASE `Shop`",
                                         "CREATE TABLE `Shop`.`Orders` (id INT, amount INT)"], drop=["Shop"]) as ds:
        yield ds


@pytest.fixture
def cs_shop(mysql_container) -> Iterator[DatasourceConfig]:
    """``lower_case_table_names=0``: database ``Shop`` holding ``Orders``, and no ``shop``."""
    with _root_with(mysql_container, ["CREATE DATABASE `Shop`",
                                      "CREATE TABLE `Shop`.`Orders` (id INT, amount INT)"], drop=["Shop"]) as ds:
        yield ds


async def _mysql_validate(ds: DatasourceConfig, datasets: list[SlayerDataset]) -> list:
    client = SlayerSQLClient(datasource=ds)
    try:
        return await validate_datasource(datasource=ds, datasets=datasets, client=client)
    finally:
        await client.aclose()
        client.close()


@pytest.mark.integration
class TestMySQLCaseInsensitiveNames:
    async def test_the_name_equality_lower_cases_schemas_and_tables(self, ci_shop: DatasourceConfig) -> None:
        """Spec: database/client-contract › A case-insensitive MySQL server is reported."""
        client = SlayerSQLClient(datasource=ci_shop)
        try:
            equality = await client.name_equality()
        finally:
            await client.aclose()
            client.close()
        assert (equality.schemas.rule, equality.tables.rule) == ("lower", "lower")
        assert equality.schema_key("Shop") == equality.schema_key("shop")

    async def test_a_request_in_another_case(self, ci_shop: DatasourceConfig) -> None:
        """Spec: models/table-names › A request in another case on a case-insensitive MySQL server."""
        client = SlayerSQLClient(datasource=ci_shop)
        try:
            report = await ingestion.ingest_datasource_report_async(ci_shop, client=client, schemas=["Shop"])
        finally:
            await client.aclose()
            client.close()
        assert [d.source_table() for d in report.datasets] == ["shop.orders"]
        assert "shop" not in report.other_schemas
        assert await _mysql_validate(ci_shop, [_shop_orders("shop.orders")]) == []

    async def test_case_differing_spellings_are_the_same_table(self, ci_shop: DatasourceConfig) -> None:
        """Spec: models/schema-drift › A case-differing spelling on a case-insensitive MySQL server."""
        models = [_shop_orders(t, name=f"m{i}") for i, t in enumerate(["Shop.orders", "Shop.Orders", "SHOP.ORDERS"])]
        assert await _mysql_validate(ci_shop, models) == []

    async def test_reingest_keeps_a_stored_spelling(self, ci_shop: DatasourceConfig, tmp_path) -> None:
        """Spec: models/table-names › Re-ingest keeps a stored spelling of the same table."""
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ci_shop)
        await storage.save_dataset(_shop_orders("Shop.orders"))
        client = SlayerSQLClient(datasource=ci_shop)
        try:
            result = await ingestion.ingest_datasource_idempotent(datasource=ci_shop, storage=storage, client=client,
                                                                  schemas=["shop"])
        finally:
            await client.aclose()
            client.close()
        assert await storage.list_datasets(data_source=ci_shop.name) == ["orders"]
        stored = await storage.get_dataset("orders", data_source=ci_shop.name)
        assert stored is not None
        assert stored.source_table() == "Shop.orders"
        assert result.skipped == []

    @pytest.mark.parametrize("requested", ["SYS", "MYSQL"])
    async def test_a_system_schema_in_another_case_is_skipped(self, ci_shop: DatasourceConfig, requested: str) -> None:
        """Spec: models/ingest-scope › A MySQL system schema in another case on a case-insensitive server is
        skipped."""
        scope = await _mysql_scope(ci_shop, requested=[requested])
        assert scope.schemas == []
        assert [(s.token, "never ingested" in s.reason) for s in scope.skipped] == [(requested, True)]


@pytest.mark.integration
class TestMySQLCaseSensitiveNames:
    async def test_the_name_equality_is_exact(self, cs_shop: DatasourceConfig) -> None:
        client = SlayerSQLClient(datasource=cs_shop)
        try:
            equality = await client.name_equality()
        finally:
            await client.aclose()
            client.close()
        assert equality.schema_key("Shop") != equality.schema_key("shop")

    async def test_a_case_differing_spelling_is_drift(self, cs_shop: DatasourceConfig) -> None:
        """Spec: models/schema-drift › A case-differing spelling on a database comparing names exactly is drift."""
        entries = await _mysql_validate(cs_shop, [_shop_orders("shop.orders")])
        assert [e.dataset_name for e in entries if isinstance(e, WholeDatasetDelete)] == ["orders"]


@pytest.mark.integration
def test_json_column_cells_are_the_servers_json_text(mysql_container: Server) -> None:
    db_name = _create_module_db(mysql_container)
    ds = _ds_config(mysql_container, db_name)
    flavour = mysql_container.flavour
    try:
        if flavour.json_cells_typed:
            check_json_cells(ds, flavour.json_cells_sql)
        else:
            client = SlayerSQLClient(datasource=ds)
            try:
                [row] = client.execute_sync(flavour.json_cells_sql).rows
            finally:
                client.close()
            assert [type(row["o"]), json.loads(row["o"]), row["jn"], row["sn"]] == [str, {"a": 1}, "null", None], row
    finally:
        _drop_module_db(mysql_container, db_name)


# ---------------------------------------------------------------------------
# What MariaDB rejects or computes inexactly (spec: sql/statement-assembly › A MariaDB server returns what a MySQL
# server returns; queries/scalar-functions › MariaDB translates the rest of the library)
# ---------------------------------------------------------------------------

_PARITY_DDL = [
    "CREATE TABLE customers (id INTEGER PRIMARY KEY, tier VARCHAR(20))",
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, region VARCHAR(20), amount DECIMAL(10, 2), customer_id INTEGER, "
    "status VARCHAR(20))",
    "INSERT INTO customers VALUES (1, 'gold'), (2, 'silver'), (3, 'silver')",
    "INSERT INTO orders VALUES (1, 'EU', 10, 2, 'ok'), (2, 'EU', 20, 3, 'bad'), (3, 'EU', 30, 3, 'bad'), "
    "(4, 'US', NULL, 3, 'bad')",
    "CREATE TABLE codes (id INTEGER PRIMARY KEY, code VARCHAR(20), payload TEXT)",
    "INSERT INTO codes VALUES (1, 'ab', '{\"flag\": true}'), (2, '12b', '{\"flag\": false}')",
]


def _parity_datasets() -> list[SlayerDataset]:
    customers = SlayerDataset(name="customers", source="customers", data_source="testmysql", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="tier", datatype=DataType.STRING)])
    orders = SlayerDataset(name="orders", source="orders", data_source="testmysql", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="region", datatype=DataType.STRING),
        DatasetField(name="amount", datatype=DataType.FLOAT, db_type="DECIMAL(10,2)"),
        DatasetField(name="customer_id", datatype=DataType.INTEGER),
        DatasetField(name="status", datatype=DataType.STRING)],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                           cardinality=RelationshipCardinality.MANY_TO_ONE)])
    codes = SlayerDataset(name="codes", source="codes", data_source="testmysql", primary_key=["id"], fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="code", datatype=DataType.STRING),
        DatasetField(name="payload", datatype=DataType.STRING)])
    return [customers, orders, codes]


@pytest.fixture(scope="module")
def _mysql_parity_storage(mysql_container: Server, tmp_path_factory) -> Iterator[YAMLStorage]:
    db_name = _create_module_db(mysql_container)
    try:
        _run_admin(mysql_container, [f"USE `{db_name}`", *_PARITY_DDL])
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_parity")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        for model in _parity_datasets():
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.fixture
def parity(_mysql_parity_storage: YAMLStorage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_mysql_parity_storage)


def _by_id(rows: list[dict[str, Any]], dataset: str, *names: str) -> dict[int, tuple[Any, ...]]:
    return {int(r[f"{dataset}.id"]): tuple(None if r[n] is None else r[n] for n in names) for r in rows}


def _num(value: Any) -> Optional[float]:
    return None if value is None else float(value)


#: ``orders.region`` / ``orders.status`` raw rows, then those of orders after the first, intersected keeping duplicates.
_INTERSECT_ALL: list[SlayerQuery | dict] = [
    {"name": "a", "population": "orders", "dimensions": [{"field": "orders.region", "alias": "region"}, {"field": "orders.status", "alias": "status"}],
     "distinct_dimension_values": False},
    {"name": "b", "population": "orders", "dimensions": [{"field": "orders.region", "alias": "region"}, {"field": "orders.status", "alias": "status"}],
     "distinct_dimension_values": False, "filters": ["orders.id > 1"]},
    {"name": "u", "operation": "intersect", "all": True, "inputs": ["a", "b"]},
]


@pytest.mark.integration
class TestMySQLServerParity:
    async def test_an_offset_function_with_a_default(self, parity: SlayerQueryEngine) -> None:
        resp = await parity.execute(SlayerQuery.model_validate({
            "population": "orders", "distinct_dimension_values": False, "dimensions": [
                "orders.id", {"field": "LAG(orders.amount, 1, 0) OVER (ORDER BY orders.id)", "alias": "lag"},
                {"field": "LEAD(orders.amount, 2, -1) OVER (ORDER BY orders.id)", "alias": "lead"}]}))
        got = {k: tuple(_num(v) for v in vs) for k, vs in _by_id(resp.data, "orders", "lag", "lead").items()}
        assert got == {1: (0.0, 30.0), 2: (10.0, None), 3: (20.0, -1.0), 4: (30.0, -1.0)}, resp.sql

    async def test_an_aggregate_ordered_with_its_null_placement(self, parity: SlayerQueryEngine) -> None:
        resp = await parity.execute(SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.region"],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}],
            "order": [{"field": "sum(orders.amount)", "direction": "asc", "nulls": "last"}]}))
        assert [(r["orders.region"], _num(r["s"])) for r in resp.data] == [("EU", 60.0), ("US", None)], resp.sql

    async def test_exact_variance_over_an_exact_numeric(self, parity: SlayerQueryEngine) -> None:
        resp = await parity.execute(SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "stddev_pop(orders.amount)", "alias": "sd"},
                                                {"metric": "var_pop(orders.amount)", "alias": "v"}]}))
        [row] = resp.data
        assert float(row["sd"]) == pytest.approx(8.16496580927726, abs=1e-12), resp.sql
        assert float(row["v"]) == pytest.approx(66.66666666666667, abs=1e-12), resp.sql
        windowed = await parity.execute(SlayerQuery.model_validate({
            "population": "orders", "distinct_dimension_values": False, "dimensions": [
                "orders.id", {"field": "VAR_POP(orders.amount) OVER (PARTITION BY orders.region)", "alias": "w"}]}))
        got = {k: _num(v) for k, (v,) in _by_id(windowed.data, "orders", "w").items()}
        assert got[4] is None, windowed.sql
        assert [got[i] for i in (1, 2, 3)] == pytest.approx([66.66666666666667] * 3, abs=1e-12), windowed.sql

    async def test_a_filter_that_holds_on_a_null_extended_related_row(self, parity: SlayerQueryEngine) -> None:
        resp = await parity.execute(SlayerQuery.model_validate({
            "population": "customers", "metrics": [{"metric": "count(customers.*)", "alias": "n"}],
            "filters": ["customers.tier = 'gold' or orders.status = 'ok'"]}))
        assert [int(r["n"]) for r in resp.data] == [2], resp.sql

    async def test_set_operations_by_server_version(
        self, parity: SlayerQueryEngine, flavour: Flavour, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        for version, native in flavour.set_operation_versions:
            patch_profile(monkeypatch, version=version)
            resp = await SlayerQueryEngine(storage=parity.storage).execute(_INTERSECT_ALL)
            rows = sorted((r["region"], r["status"]) for r in resp.data)
            assert rows == [("EU", "bad"), ("EU", "bad"), ("US", "bad")], (version, resp.sql)
            tree = sqlglot.parse_one(resp.sql or "", read="mysql")
            assert any(n.args.get("distinct") is False for n in tree.find_all(sqlglot_exp.Intersect)) is native, (
                version, resp.sql)

    async def test_the_rest_of_the_library_runs(self, parity: SlayerQueryEngine) -> None:
        resp = await parity.execute(SlayerQuery.model_validate({
            "population": "codes", "distinct_dimension_values": False, "filters": ["codes.code ~ 'b'"], "dimensions": [
                "codes.id", {"field": "regexp_extract(codes.code, '(x)?b', 1)", "alias": "g"},
                {"field": "TRY_CAST(codes.code AS INT)", "alias": "n"},
                {"field": "json_value(codes.payload, '$.flag')", "alias": "f"}]}))
        assert _by_id(resp.data, "codes", "g", "n", "f") == {1: ("", None, "true"), 2: ("", None, "false")}, resp.sql

    @pytest.mark.parametrize(("expr", "expected"), [
        ("regexp_extract(lib.code, 'x*')", {i: (None if i == 5 else "") for i in range(1, 11)}),
        ("regexp_extract(lib.s, '(\\w+) (\\w+)', 2)", {i: ("Lovelace" if i == 6 else None) for i in range(1, 11)}),
        ("regexp_extract(lib.s, '(^b)|(b)', 2)", {i: ("b" if i in (3, 8, 9) else None) for i in range(1, 11)}),
        ("regexp_extract(lib.s, '(b$)|(b)', 2)", {i: {3: "b", 8: "", 9: "b"}.get(i) for i in range(1, 11)}),
    ], ids=["zero-length-match", "several-captures", "start-anchor-in-a-later-match", "end-anchor-mid-value"])
    async def test_regexp_extract_edges(self, _mysql_dev2120_storage, expr: str, expected: dict[int, Any]) -> None:
        resp = await SlayerQueryEngine(storage=_mysql_dev2120_storage).execute(lib_query(expr))
        assert {int(r["lib.id"]): r["v"] for r in resp.data} == expected, resp.sql


# ---------------------------------------------------------------------------
# Exact decimals (spec: queries/exact-decimals)
# ---------------------------------------------------------------------------
@pytest.fixture
def mysql_decimals_env(mysql_container):
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            for statement in decimal_statements("mysql"):
                cur.execute(statement)
        conn.commit()
    finally:
        conn.close()
    storage = YAMLStorage(base_dir=tempfile.mkdtemp())
    run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
    run_sync(storage.save_dataset(big_dataset(data_source="testmysql")))
    yield SlayerQueryEngine(storage=storage)
    _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
async def test_decimals_are_exact_mysql(mysql_decimals_env: SlayerQueryEngine) -> None:
    await check_decimal_scenarios(mysql_decimals_env, dialect="mysql")


# ---------------------------------------------------------------------------
# Reflected nullability and enforced non-null key members (spec: models/fk-ingestion)
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def non_null_ds(mysql_container) -> Iterator[DatasourceConfig]:
    db_name = _create_module_db(mysql_container)
    conn = _admin_connect(mysql_container, dbname=db_name)
    try:
        with conn.cursor() as cur:
            cur.execute(non_null_ddl("nn_people"))
    finally:
        conn.close()
    try:
        yield _ds_config(mysql_container, db_name)
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestMySQLNonNullIngestion(NonNullIngestionChecks):
    pass


# ---------------------------------------------------------------------------
# Conditioned relationships (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › The
# boundary instant)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _mysql_conditioned_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in conditioned_statements("mysql"):
                    cur.execute(stmt)
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_conditioned")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        for model in conditioned_datasets(data_source="testmysql"):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.fixture
def mysql_conditioned(_mysql_conditioned_storage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_mysql_conditioned_storage)


@pytest.mark.integration
class TestMySQLConditionedRelationships:
    async def test_tier_at_sale_tier_now_and_as_of(self, mysql_conditioned: SlayerQueryEngine) -> None:
        await check_tiers(mysql_conditioned)

    async def test_a_joined_alias_hop_into_a_query_backed_dataset(self, mysql_conditioned: SlayerQueryEngine) -> None:
        await check_query_backed_hop(mysql_conditioned)

    async def test_the_boundary_instant_joins_no_version(self, mysql_conditioned: SlayerQueryEngine) -> None:
        await check_boundary(mysql_conditioned)

    async def test_the_level_in_effect_at_a_step(self, mysql_conditioned: SlayerQueryEngine) -> None:
        await check_points(mysql_conditioned)

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _mysql_to_many_storage(mysql_container, tmp_path_factory):
    db_name = _create_module_db(mysql_container)
    try:
        conn = _admin_connect(mysql_container, dbname=db_name)
        try:
            with conn.cursor() as cur:
                for stmt in to_many_statements("mysql"):
                    cur.execute(stmt)
        finally:
            conn.close()
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("mysql_to_many")))
        run_sync(storage.save_datasource(_ds_config(mysql_container, db_name)))
        for model in to_many_datasets(data_source="testmysql"):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        _drop_module_db(mysql_container, db_name)


@pytest.mark.integration
class TestMySQLToManyRestrictions:
    @pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
    async def test_a_restriction_across_a_to_many_relationship(self, _mysql_to_many_storage, name: str) -> None:
        await run_scenario(SlayerQueryEngine(storage=_mysql_to_many_storage), name)
