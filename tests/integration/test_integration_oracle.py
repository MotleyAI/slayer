"""Live Oracle suite on 18c XE, 21c XE and 23ai Free: the Tier-1 checks through the shared modules, plus Oracle's own.

Each module fixture seeds a fresh user (Oracle's schema). ``SLAYER_ORACLE_IMAGE`` picks one image; unset runs all
three. Skipped when ``testcontainers[oracle]`` or ``oracledb`` is missing, or Docker is unreachable.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import statistics
import tempfile
import time
import uuid
from collections import Counter
from collections.abc import Callable, Generator, Iterable, Iterator
from datetime import date, datetime, time as time_of_day, timedelta, timezone
from decimal import Decimal
from typing import Any

import pytest
import sqlalchemy as sa
import sqlglot
from sqlglot import exp
from sqlalchemy import event
from pydantic import BaseModel, ConfigDict
from sqlalchemy.exc import DBAPIError
from sqlalchemy.pool import QueuePool

from slayer.async_utils import run_sync
from slayer.core import errors as core_errors
from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import DatasourceFieldError, SlayerError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import SqlClientError, StatementTimedOut
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import (
    IngestionScanReport,
    ingest_datasource_idempotent,
    ingest_datasource_report_async,
)
from slayer.live_schema.schema_scope import IngestScope, SchemaContext, resolve_ingest_scope, sql_table_location
from slayer.sql.dialects import get_dialect
from slayer.storage.yaml_storage import YAMLStorage
from tests._array_agg_fixtures import check_array_agg_refused
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._array_agg_fixtures import orders_statements as array_agg_statements
from tests._cast_fixtures import check_author_casts, check_boolean_casts, check_try_cast_targets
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
    DST_NAIVE,
    HOURLY_COUNT,
    HOURLY_START,
    NY,
    ROWS as TZ_ROWS,
    Table as TzTable,
    amount as tz_amount,
    by_id as tz_by_id,
    day as tz_day,
    default_datasets as tz_datasets,
    default_tables as tz_tables,
    local as tz_local,
    m as tz_m,
    naive,
    q as tz_q,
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
from tests._dev2137_fixtures import assignments_dataset, assignments_statements, check_list_refusals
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
from tests._dotted_schema import DottedSchemaChecks, Seed, seed_statements as dotted_seed_statements
from tests._engine_helpers import disposable_engine
from tests._exact_decimal_fixtures import big_dataset, check_decimal_scenarios, decimal_statements
from tests._list_mixed_numbers import (
    check_mixed_numbers_refused,
    mixed_numbers_dataset,
    mixed_numbers_statements,
)
from tests._multi_row_insert import insert_rows
from tests._non_null_ingestion import NonNullIngestionChecks, non_null_ddl
from tests._reserved_alias_probe import (
    ORACLE_KEYWORDS_SQL,
    dialect_keywords,
    keyword_universe,
    sa_statement_fails,
    unquoted_alias_failures,
)
from tests.integration import _column_names as column_names_fixture
from tests.integration import _dev2458_matrix as dev2458
from tests.integration._consecutive_periods_calendar import (
    CALENDAR_CASES,
    assert_calendar_streak,
    seed_statements as streak_seed_statements,
    streak_dataset,
)
from tests.integration._dollar_names import (
    DOLLAR_SCHEMA_ROWS,
    EXACT_ROWS,
    FOLDED_ROWS,
    UNDERSCORE_ROWS,
    DollarSeed,
    check_dollar_default_schema,
    check_dollar_schema,
    check_dollar_table,
    check_quoted_dollar_name,
    check_underscore_table,
)
from tests.integration._dev2015_server import (
    check_all as check_spine_all,
    server_datasets as spine_datasets,
    server_datasets_ts as spine_datasets_ts,
    server_statements as spine_statements,
    with_granularities,
)
from tests.integration._json_cells import check_json_cells
from tests.integration._live_env import skip_unavailable
from tests.integration._one_request import MARKERS, PATHS
from tests.integration._oracle_datafiles import oracle_container_kwargs
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("testcontainers.oracle")
oracledb = pytest.importorskip("oracledb")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.oracle import OracleDbContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pytestmark = pytest.mark.integration

_USER, _PASSWORD = "slayer", "slayer_pw"
# Owns no tables; reads ``_USER``'s.
_READER, _READER_PASSWORD = "reader", "reader_pw"
_QUOTED_SCHEMA = "Sales Data"
# A plain name Python's ``str.upper()`` folds to ``STRASSE_1``; Oracle to ``STRAßE_1``.
_FOLDED_SCHEMA = "straße_1"
_DS = "ora"
_DATABASE = "Oracle"

_SECOND_USER = [
    f"CREATE USER {_READER} IDENTIFIED BY {_READER_PASSWORD}",
    f"GRANT CREATE SESSION TO {_READER}",
    f"GRANT SELECT ON {_USER}.orders TO {_READER}",
    f"GRANT SELECT ON {_USER}.customers TO {_READER}",
    f'CREATE USER "{_QUOTED_SCHEMA}" IDENTIFIED BY {_READER_PASSWORD}',
    f"CREATE USER {_FOLDED_SCHEMA} IDENTIFIED BY {_READER_PASSWORD}",
]
_CURRENT_SCHEMA = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AS s FROM dual"


class _Release(BaseModel):
    """An image's major release and the service name of its default pluggable database."""

    model_config = ConfigDict(frozen=True)
    major: int
    service_name: str


IMAGE_ENV = "SLAYER_ORACLE_IMAGE"
_IMAGES = {
    "gvenzl/oracle-xe:18-slim-faststart": _Release(major=18, service_name="XEPDB1"),
    "gvenzl/oracle-xe:21-slim": _Release(major=21, service_name="XEPDB1"),
    "gvenzl/oracle-free:23-slim-faststart": _Release(major=23, service_name="FREEPDB1"),
}


def _selected_images() -> list[str]:
    """``$SLAYER_ORACLE_IMAGE`` alone when set (an image outside the three fails the run), else all three."""
    chosen = os.environ.get(IMAGE_ENV, "").strip()
    if not chosen:
        return list(_IMAGES)
    if chosen not in _IMAGES:
        raise ValueError(f"{IMAGE_ENV}={chosen!r} names none of {sorted(_IMAGES)}")
    return [chosen]


_SNAPSHOT_WAIT_SECONDS = 30

_SEED = [
    "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY, region VARCHAR2(10))",
    "INSERT INTO customers VALUES (1, 'EU')",
    "INSERT INTO customers VALUES (2, 'US')",
    "INSERT INTO customers VALUES (3, 'EU')",
    "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, status VARCHAR2(20), amount NUMBER(12,2), "
    "customer_id NUMBER(10) REFERENCES customers (id), ordered_at DATE)",
    "INSERT INTO orders VALUES (1, 'paid', 100.25, 1, DATE '2024-01-02')",
    "INSERT INTO orders VALUES (2, 'paid', 200.50, 2, DATE '2024-01-01')",
    "INSERT INTO orders VALUES (3, 'open', 50.00, 3, DATE '2024-01-03')",
]


@pytest.fixture(scope="module", autouse=True)
def _docker_available_or_skip() -> None:
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        skip_unavailable(f"Docker not available: {exc}")


class _Server:
    def __init__(self, container: Any, *, release: _Release) -> None:
        self.host = container.get_container_host_ip()
        self.port = int(container.get_exposed_port(1521))
        self.service_name = release.service_name
        self.major = release.major
        self.session_read_only = release.major >= 23
        self.system_password = container.oracle_password

    @property
    def target(self) -> dict[str, Any]:
        return {"host": self.host, "port": self.port, "service_name": self.service_name}

    def datasource(self, name: str = _DS, **overrides: Any) -> DatasourceConfig:
        fields: dict[str, Any] = dict(
            type="oracle", host=self.host, port=self.port, username=_USER, password=_PASSWORD,
            service_name=self.service_name,
        )
        return DatasourceConfig(name=name, **{**fields, **overrides})

    def reader(self, name: str = "ora_reader", **overrides: Any) -> DatasourceConfig:
        return self.datasource(name=name, username=_READER, password=_READER_PASSWORD, **overrides)

    def url(self, user: str = _USER, password: str = _PASSWORD) -> str:
        return f"oracle+oracledb://{user}:{password}@{self.host}:{self.port}/?service_name={self.service_name}"

    def system_connection(self) -> Any:
        return oracledb.connect(user="system", password=self.system_password, **self.target)

    def system_run(self, statements: Iterable[str]) -> None:
        _run_all(list(statements), user="system", password=self.system_password, **self.target)

    def system_rows(self, sql: str, **binds: Any) -> list[tuple[Any, ...]]:
        conn = self.system_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(sql, **binds)
                return list(cur.fetchall())
        finally:
            conn.close()


def _run_all(statements: list[str], **connect: Any) -> None:
    conn = oracledb.connect(**connect)
    try:
        with conn.cursor() as cur:
            for statement in statements:
                cur.execute(statement)
        conn.commit()
    finally:
        conn.close()


def _await_read_only_reads(*, tables: Iterable[str], **connect: Any) -> None:
    """Wait until a read-only transaction reads each table: one begun seconds after its DDL fails with ORA-01466."""
    deadline = time.monotonic() + _SNAPSHOT_WAIT_SECONDS
    conn = oracledb.connect(**connect)
    try:
        for table in tables:
            while True:
                try:
                    with conn.cursor() as cur:
                        cur.execute("SET TRANSACTION READ ONLY")
                        cur.execute(f"SELECT COUNT(*) FROM {table}")
                        cur.fetchall()
                    break
                except oracledb.DatabaseError as exc:
                    if "ORA-01466" not in str(exc) or time.monotonic() > deadline:
                        raise
                    time.sleep(0.5)
                finally:
                    conn.rollback()
    finally:
        conn.close()


@pytest.fixture(scope="module", params=_selected_images(), ids=lambda image: str(_IMAGES[image].major))
def oracle(request: pytest.FixtureRequest) -> Iterator[_Server]:
    release = _IMAGES[request.param]
    try:
        container = OracleDbContainer(request.param, username=_USER, password=_PASSWORD,
                                      **oracle_container_kwargs()).start()
    except Exception as exc:  # noqa: BLE001 — any start failure is an unavailable environment
        skip_unavailable(f"Oracle {request.param} did not start: {exc}")
    try:
        server = _Server(container, release=release)
        _run_all(_SEED, user=_USER, password=_PASSWORD, **server.target)
        server.system_run(_SECOND_USER)
        _await_read_only_reads(tables=[f"{_USER}.orders"], user=_READER, password=_READER_PASSWORD, **server.target)
        yield server
    finally:
        engine_factory.reset_cache()
        container.stop()


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@contextlib.contextmanager
def _seeded_user(server: _Server, statements: Iterable[str], *, name: str = _DS) -> Generator[DatasourceConfig]:
    """A fresh user owning the tables ``statements`` create; the datasource connects as it."""
    user = f"T_{uuid.uuid4().hex[:12].upper()}"
    server.system_run([
        f'CREATE USER {user} IDENTIFIED BY "{_PASSWORD}" QUOTA UNLIMITED ON USERS',
        f"GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW TO {user}",
    ])
    try:
        _run_all(list(statements), user=user, password=_PASSWORD, **server.target)
        if not server.session_read_only:
            tables = [t for (t,) in server.system_rows("SELECT table_name FROM all_tables WHERE owner = :o", o=user)]
            _await_read_only_reads(tables=tables, user=user, password=_PASSWORD, **server.target)
        yield server.datasource(name=name, username=user, password=_PASSWORD)
    finally:
        engine_factory.reset_cache()
        with contextlib.suppress(Exception):
            server.system_run([f"DROP USER {user} CASCADE"])


def _storage(base_dir: str, datasource: DatasourceConfig, datasets: Iterable[SlayerDataset]) -> YAMLStorage:
    storage = YAMLStorage(base_dir=base_dir)
    run_sync(storage.save_datasource(datasource))
    for model in datasets:
        run_sync(storage.save_dataset(model))
    return storage


def _orders_rows(rows: Iterable[tuple[int, str, float, int, str]]) -> list[str]:
    return [f"({i}, '{status}', {amount}, {customer}, TIMESTAMP '{ts}', DATE '{ts[:10]}')"
            for i, status, amount, customer, ts in rows]


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=sql_client, **kwargs)
    finally:
        await sql_client.aclose()
        sql_client.close()


def _ingested(ds: DatasourceConfig, name: str) -> SlayerDataset:
    return next(m for m in run_sync(_ingest(ds)) if m.name.lower() == name)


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
_AMOUNTS = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
_CUSTOMER_IDS = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]
_PCT_AMOUNTS = [100.0, 200.0, 50.0, 150.0, 300.0, 25.0, 10.01]
_ORDERS_DDL = ("CREATE TABLE orders (id NUMBER(10), status VARCHAR2(20), amount BINARY_DOUBLE, customer_id NUMBER(10), "
               "created_at TIMESTAMP(6), created_on DATE)")

_BASE_SEED = [
    "CREATE TABLE customers (id NUMBER(10), name VARCHAR2(50), region VARCHAR2(10))",
    _ORDERS_DDL,
    insert_rows("customers", ["(1, 'Acme Corp', 'US')", "(2, 'Globex', 'EU')", "(3, 'Initech', 'US')"],
                dialect="oracle"),
    insert_rows("orders", _orders_rows(_BASE_ORDERS), dialect="oracle"),
    "CREATE TABLE pct_amounts (id NUMBER(10), amount BINARY_DOUBLE)",
    insert_rows("pct_amounts", [f"({i}, {a})" for i, a in enumerate(_PCT_AMOUNTS, start=1)], dialect="oracle"),
    *streak_seed_statements(
        int_type="NUMBER(10)", timestamp_type="TIMESTAMP(6)", text_type="VARCHAR2(32)", float_type="BINARY_DOUBLE",
        typed_temporals=True, dialect="oracle",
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
def _oracle_base(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, _BASE_SEED) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_env")), ds, _base_datasets()), ds


@pytest.fixture
def oracle_env(_oracle_base) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_oracle_base[0])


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


async def _count(engine: SlayerQueryEngine, *filters: str) -> int:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": list(filters),
    }))
    return int(resp.data[0]["orders._count"])


class TestOracleQueries:
    async def test_try_cast_integer_targets(self, oracle_env: SlayerQueryEngine) -> None:
        await check_try_cast_targets(oracle_env, dataset="orders")

    async def test_author_casts(self, oracle_env: SlayerQueryEngine) -> None:
        await check_author_casts(oracle_env, dataset="orders")
        await check_boolean_casts(oracle_env, dataset="orders")

    async def test_count_all(self, oracle_env: SlayerQueryEngine) -> None:
        assert await _count(oracle_env) == 6

    async def test_regex_literal_extension_column(self, oracle_env: SlayerQueryEngine) -> None:
        """A ``(?:...)`` regex literal and a ``%`` LIKE pattern execute verbatim."""
        orders = await oracle_env.storage.get_dataset("orders")
        assert orders is not None
        native = "CASE WHEN status LIKE '%pend%' OR status = '(?i)(?:too complicated|too complex)' THEN 1 ELSE 0 END"
        await oracle_env.storage.save_dataset(orders.model_copy(update={"name": "orders_rx", "fields": [
            *orders.fields, DatasetField(name="rx", expression=ExpressionObject(nonportable_dialects=[
                DialectEntry(dialect="ORACLE", expression=native)]), datatype=DataType.FLOAT),
        ]}))
        result = await oracle_env.execute(query=SlayerQuery(
            population="orders_rx", dimensions=[QueryDimension(field="orders_rx.rx")],
            metrics=[QueryMetric(metric="count(orders_rx.*)")],
        ))
        assert {int(r["orders_rx.rx"]): r["orders_rx._count"] for r in result.data} == {1: 2, 0: 4}

    async def test_sum_measure(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "sum(orders.total)"}],
        }))
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(875.0)

    @pytest.mark.parametrize("filt", ["lower(orders.status) = 'completed'", "substr(orders.status, 1, 4) = 'comp'"])
    async def test_string_hygiene_functions_execute(self, oracle_env: SlayerQueryEngine, filt: str) -> None:
        assert await _count(oracle_env, filt) == 3

    @pytest.mark.parametrize(("filt", "expected"), [("trunc(orders.total) >= 100", 4),
                                                    ("trunc(orders.total / 40.0) == 2", 1)])
    async def test_trunc_truncates_toward_zero(self, oracle_env: SlayerQueryEngine, filt: str, expected: int) -> None:
        assert await _count(oracle_env, filt) == expected

    async def test_avg_measure(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "avg(orders.avg_amount)"}],
        }))
        assert float(result.data[0]["orders.avg_amount_avg"]) == pytest.approx(875.0 / 6)

    async def test_group_by_status(self, oracle_env: SlayerQueryEngine) -> None:
        assert await _count_by(oracle_env, dimension="status") == {"completed": 3, "pending": 2, "cancelled": 1}

    @pytest.mark.parametrize(("filt", "expected"), [
        ("orders.status == 'completed'", 3), ("orders.total > 100", 3),
        ("orders.status == 'completed' or orders.status == 'pending'", 5),
    ])
    async def test_filter(self, oracle_env: SlayerQueryEngine, filt: str, expected: int) -> None:
        assert await _count(oracle_env, filt) == expected

    async def test_order_by_desc(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        }))
        assert result.data[0]["orders.status"] == "completed"

    async def test_limit(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "limit": 2,
        }))
        assert result.row_count == 2

    async def test_limit_offset(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "orders.status", "direction": "asc"}], "limit": 2, "offset": 1,
        }))
        assert [r["orders.status"] for r in result.data] == ["completed", "pending"]

    async def test_multiple_measures(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.total)"}],
            "dimensions": ["orders.status"],
        }))
        completed = next(r for r in result.data if r["orders.status"] == "completed")
        assert completed["orders._count"] == 3
        assert float(completed["orders.total_sum"]) == pytest.approx(450.0)

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_month_granularity(self, oracle_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(oracle_env, field=column, granularity="month") == {
            "2024-01-01": 2, "2024-02-01": 2, "2024-03-01": 2,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_granularity(self, oracle_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(oracle_env, field=column, granularity="week") == {
            "2024-01-15": 2, "2024-02-05": 1, "2024-02-12": 1, "2024-02-26": 1, "2024-03-04": 1,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_sunday_granularity(self, oracle_env: SlayerQueryEngine, column: str) -> None:
        assert await _week_buckets(oracle_env, field=column, granularity="week_sunday") == {
            "2024-01-14": 2, "2024-02-04": 1, "2024-02-11": 1, "2024-02-25": 1, "2024-03-10": 1,
        }

    @pytest.mark.parametrize(("column", "granularity", "date_range", "expected"), [
        ("created_at", "month", ["2024-01-01", "2024-02-28"], 4),
        ("created_on", "day", ["2024-02-10", "2024-03-01"], 3),
    ])
    async def test_date_range(self, oracle_env: SlayerQueryEngine, column: str, granularity: str,
                              date_range: list[str], expected: int) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{"field": f"orders.{column}", "granularity": granularity, "date_range": date_range}],
        }))
        assert sum(r["orders._count"] for r in result.data) == expected

    async def test_time_shift_with_date_range(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH,
                                           date_range=["2024-03-01", "2024-03-31"])],
            metrics=[QueryMetric(metric="sum(orders.total)"),
                     QueryMetric(metric="time_shift(sum(orders.total), -1, 'month')", alias="prev_month")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(375.0)
        assert float(result.data[0]["prev_month"]) == pytest.approx(200.0)

    async def test_consecutive_periods_with_boolean_predicate(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="sum(orders.total)"),
                     QueryMetric(metric="consecutive_periods(sum(orders.total) > 200)", alias="positive_run")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert [r["positive_run"] for r in result.data] == [1, 0, 1]

    @pytest.mark.parametrize("column,granularity", CALENDAR_CASES)
    async def test_consecutive_periods_breaks_on_calendar_gap(
        self, oracle_env: SlayerQueryEngine, column: str, granularity: str,
    ) -> None:
        await assert_calendar_streak(oracle_env, field=column, granularity=granularity)

    @pytest.mark.parametrize(("metric", "expected"), [("change(sum(orders.total))", 175.0),
                                                      ("change_pct(sum(orders.total))", 0.875)])
    async def test_change_with_date_range(self, oracle_env: SlayerQueryEngine, metric: str, expected: float) -> None:
        result = await oracle_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH,
                                           date_range=["2024-03-01", "2024-03-31"])],
            metrics=[QueryMetric(metric="sum(orders.total)"), QueryMetric(metric=metric, alias="v")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 1
        assert float(result.data[0]["v"]) == pytest.approx(expected)

    async def test_multiple_date_range_shifts(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH,
                                           date_range=["2024-02-01", "2024-02-29"])],
            metrics=[QueryMetric(metric="sum(orders.total)"),
                     QueryMetric(metric="time_shift(sum(orders.total), -1, 'month')", alias="prev"),
                     QueryMetric(metric="time_shift(sum(orders.total), 1, 'month')", alias="next")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 1
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(200.0)
        assert float(result.data[0]["prev"]) == pytest.approx(300.0)
        assert float(result.data[0]["next"]) == pytest.approx(375.0)


class TestOracleInvariants:
    async def test_sum_of_grouped_counts_equals_total(self, oracle_env: SlayerQueryEngine) -> None:
        grouped = await _count_by(oracle_env, dimension="status")
        assert sum(grouped.values()) == await _count(oracle_env) == 6

    async def test_adding_a_measure_keeps_rows(self, oracle_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"], "metrics": [{"metric": f} for f in measures],
            })

        narrow = await oracle_env.execute(query=query("count(orders.*)"))
        wide = await oracle_env.execute(query=query("count(orders.*)", "sum(orders.total)", "median(orders.total)"))
        assert wide.row_count == narrow.row_count == 3
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {
            r["orders.status"]: r["orders._count"] for r in narrow.data
        }


# ---------------------------------------------------------------------------
# Median / percentile, DISTINCT aggregates, statistics
# ---------------------------------------------------------------------------


class TestOracleMedianPercentile:
    async def test_median_and_percentiles_are_exact(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "median(orders.total)", "alias": "p50"},
                        {"metric": "percentile(orders.total, p=0.9)", "alias": "p90"},
                        {"metric": "percentile(orders.total, p=0.25)", "alias": "p25"}],
        }))
        row = result.data[0]
        assert (float(row["p50"]), float(row["p90"]), float(row["p25"])) == pytest.approx((125.0, 250.0, 81.25))

    async def test_grouped_median_is_exact(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "median(orders.total)", "alias": "p50"}],
        }))
        by_status = {r["orders.status"]: float(r["p50"]) for r in result.data}
        assert by_status == pytest.approx({"completed": 150, "pending": 175, "cancelled": 75})

    async def test_p90_is_interpolated(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "pct_amounts",
            "metrics": [{"metric": "percentile(pct_amounts.amount, p=0.9)", "alias": "p90"}],
        }))
        assert float(result.data[0]["p90"]) == pytest.approx(240.0)

    async def test_emits_no_approx_percentile(self, oracle_env: SlayerQueryEngine) -> None:
        dry = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "median(orders.total)"}],
        }), dry_run=True)
        assert dry.sql is not None
        assert "APPROX_PERCENTILE" not in dry.sql.upper()


@pytest.fixture(scope="module")
def _oracle_dev2458(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, dev2458.statements(dialect="oracle")) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_dev2458")), ds, dev2458.datasets(data_source=_DS))


class TestOracleDistinctAndPercentiles:
    """Spec: aggregations/distinct-and-percentiles › Every database agrees on the discrete percentile; Text and date on
    every database."""

    @pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_types], ids=lambda c: c.__name__)
    async def test_matrix(self, _oracle_dev2458, check) -> None:
        await dev2458.run_check(check, storage=_oracle_dev2458)


class TestOracleStatAggregations:
    @pytest.mark.parametrize("formula,expected", [
        ("stddev_samp(orders.total)", statistics.stdev(_AMOUNTS)),
        ("stddev_pop(orders.total)", statistics.pstdev(_AMOUNTS)),
        ("var_samp(orders.total)", statistics.variance(_AMOUNTS)),
        ("var_pop(orders.total)", statistics.pvariance(_AMOUNTS)),
        ("corr(orders.total, other=orders.customer_id)", statistics.correlation(_AMOUNTS, _CUSTOMER_IDS)),
        ("covar_samp(orders.total, other=orders.customer_id)", statistics.covariance(_AMOUNTS, _CUSTOMER_IDS)),
        ("covar_pop(orders.total, other=orders.customer_id)",
         statistics.covariance(_AMOUNTS, _CUSTOMER_IDS) * (len(_AMOUNTS) - 1) / len(_AMOUNTS)),
    ])
    async def test_native_statistic(self, oracle_env: SlayerQueryEngine, formula: str, expected: float) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": formula, "alias": "v"}],
        }))
        assert float(result.data[0]["v"]) == pytest.approx(expected, rel=1e-6)

    async def test_approx_distinct(self, oracle_env: SlayerQueryEngine) -> None:
        result = await oracle_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [{"metric": "count_distinct_approx(orders.customer_id)", "alias": "v"}],
        }))
        assert int(result.data[0]["v"]) == 3
        assert "APPROX_COUNT_DISTINCT(" in (result.sql or "").upper()


# ---------------------------------------------------------------------------
# Cross-dataset + multistage (Oracle's own keys)
# ---------------------------------------------------------------------------

_CROSS_ORDERS = [
    (1, "completed", 100.0, 1, "2024-01-15 10:00:00"),
    (2, "completed", 200.0, 1, "2024-01-20 11:00:00"),
    (3, "pending", 50.0, 2, "2024-02-10 09:00:00"),
    (4, "completed", 150.0, 2, "2024-02-15 14:00:00"),
    (5, "completed", 300.0, 3, "2024-03-01 08:00:00"),
    (6, "pending", 25.0, 1, "2024-03-10 16:00:00"),
]


@pytest.fixture(scope="module")
def _oracle_cross(oracle: _Server, tmp_path_factory):
    seed = [
        "CREATE TABLE customers (id NUMBER(10), name VARCHAR2(50), region VARCHAR2(10), score BINARY_DOUBLE)",
        _ORDERS_DDL,
        insert_rows("customers", ["(1, 'Alice', 'US', 90.0)", "(2, 'Bob', 'EU', 60.0)", "(3, 'Charlie', 'US', 80.0)"],
                    dialect="oracle"),
        insert_rows("orders", _orders_rows(_CROSS_ORDERS), dialect="oracle"),
    ]
    with _seeded_user(oracle, seed) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_cross")), ds, [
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


@pytest.fixture
def oracle_cross_env(_oracle_cross) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_oracle_cross)


class TestCrossModelAndMultistageOracle:
    async def test_cross_model_measure(self, oracle_cross_env: SlayerQueryEngine) -> None:
        result = await oracle_cross_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="avg(customers.avg_score)")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 3
        assert [float(r["customers.avg_score_avg"]) for r in result.data] == pytest.approx([90.0, 60.0, 85.0])

    async def test_query_list_named(self, oracle_cross_env: SlayerQueryEngine) -> None:
        inner = SlayerQuery(
            name="monthly", population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        outer = SlayerQuery(population="monthly", metrics=[QueryMetric(metric="count(monthly.*)")])
        result = await oracle_cross_env.execute(query=[inner, outer])
        assert result.data[0]["monthly._count"] == 3

    async def test_create_model_from_query(self, oracle_cross_env: SlayerQueryEngine) -> None:
        source = SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")],
        )
        saved = await oracle_cross_env.create_dataset_from_query(query=source, name="ora_monthly")
        assert saved.source_queries is not None
        result = await oracle_cross_env.execute(
            query=SlayerQuery(population="ora_monthly", metrics=[QueryMetric(metric="count(ora_monthly.*)")]))
        assert result.data[0]["ora_monthly._count"] == 3

    async def test_sql_dimension(self, oracle_cross_env: SlayerQueryEngine) -> None:
        result = await oracle_cross_env.execute(query=SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="CASE WHEN orders.amount > 100 THEN 'high' ELSE 'low' END", alias="tier")],
            metrics=[QueryMetric(metric="count(orders.*)")],
        ))
        assert {r["tier"]: r["orders._count"] for r in result.data} == {"high": 3, "low": 3}

    async def test_grouped_counts_across_join_sum_to_total(self, oracle_cross_env: SlayerQueryEngine) -> None:
        result = await oracle_cross_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        assert {r["customers.region"]: int(r["n"]) for r in result.data} == {"US": 4, "EU": 2}

    async def test_joined_measure_keeps_rows(self, oracle_cross_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"], "metrics": [{"metric": f} for f in measures],
            })

        narrow = await oracle_cross_env.execute(query=query("count(*)"))
        wide = await oracle_cross_env.execute(query=query("count(*)", "avg(customers.avg_score)"))
        assert wide.row_count == narrow.row_count == 2
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {"completed": 4, "pending": 2}


# ---------------------------------------------------------------------------
# Native Oracle expressions: a derived chain, a windowed field; epoch; Mode-A escaping
# ---------------------------------------------------------------------------


def _native(expression: str) -> ExpressionObject:
    return ExpressionObject(nonportable_dialects=[DialectEntry(dialect="ORACLE", expression=expression)])


@pytest.fixture(scope="module")
def _oracle_native(oracle: _Server, tmp_path_factory):
    seed = [
        "CREATE TABLE b_tbl (id NUMBER(10), foo_raw BINARY_DOUBLE)",
        "CREATE TABLE a_tbl (id NUMBER(10), bar BINARY_DOUBLE, b_id NUMBER(10), raw_a BINARY_DOUBLE)",
        insert_rows("b_tbl", ["(1, 200.0)", "(2, 50.0)"], dialect="oracle"),
        insert_rows("a_tbl", ["(10, 4.0, 1, 100.0)", "(11, 1.0, 2, 5.0)"], dialect="oracle"),
        "CREATE TABLE planets (id NUMBER(10), name VARCHAR2(20), mass BINARY_DOUBLE)",
        insert_rows("planets", ["(1, 'Mercury', 0.33)", "(2, 'Venus', 4.87)", "(3, 'Earth', 5.97)",
                                "(4, 'Mars', 0.642)", "(5, 'Jupiter', 1898.0)", "(6, 'Saturn', 568.0)"],
                    dialect="oracle"),
        "CREATE TABLE ep (id NUMBER(10), ts TIMESTAMP(6), d DATE)",
        insert_rows("ep", ["(1, TIMESTAMP '1970-01-01 00:00:00.999999', DATE '1970-01-02')",
                           "(2, TIMESTAMP '2024-01-01 00:00:01.500000', DATE '1969-12-31')"], dialect="oracle"),
    ]
    with _seeded_user(oracle, seed) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_native")), ds, [
            SlayerDataset(name="b_tbl", data_source=_DS, source="b_tbl", fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="foo_raw", expression="foo_raw", datatype=DataType.FLOAT),
                DatasetField(name="foo_normalized", expression=_native("foo_raw / 100.0"), datatype=DataType.FLOAT),
            ], primary_key=['id']),
            SlayerDataset(name="a_tbl", data_source=_DS, source="a_tbl", fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="bar", expression="bar", datatype=DataType.FLOAT),
                DatasetField(name="b_id", expression="b_id", datatype=DataType.INTEGER),
                DatasetField(name="raw_a", expression="raw_a", datatype=DataType.FLOAT),
                DatasetField(name="ratio_using_derived", expression=_native("a_tbl.bar / b_tbl.foo_normalized"),
                             datatype=DataType.FLOAT),
            ], primary_key=['id'], relationships=[DatasetRelationship(to="b_tbl", from_columns=["b_id"],
                                                                      to_columns=["id"])]),
            SlayerDataset(name="planets", source="planets", data_source=_DS, fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="mass", expression="mass", datatype=DataType.FLOAT),
                DatasetField(name="rn", expression=_native("row_number() over (order by mass desc)"),
                             datatype=DataType.FLOAT),
            ], primary_key=['id']),
            SlayerDataset(name="ep", source="ep", data_source=_DS, fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="ts", expression="ts", datatype=DataType.DATETIME),
                DatasetField(name="d", expression="d", datatype=DataType.DATE)], primary_key=['id']),
        ])


@pytest.fixture
def oracle_native(_oracle_native) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_oracle_native)


async def test_cross_model_derived_columnsql(oracle_native: SlayerQueryEngine) -> None:
    response = await oracle_native.execute(SlayerQuery(
        population="a_tbl",
        dimensions=[QueryDimension(field="a_tbl.id"), QueryDimension(field="a_tbl.ratio_using_derived")],
        order=[OrderItem(field="a_tbl.id", direction="asc")],
    ))
    assert [float(r["a_tbl.ratio_using_derived"]) for r in response.data] == [pytest.approx(2.0)] * 2


async def test_filter_on_windowed_column(oracle_native: SlayerQueryEngine) -> None:
    """A filter on a windowed field applies outside the materialised window."""
    result = await oracle_native.execute(SlayerQuery.model_validate(
        {"population": "planets", "dimensions": ["planets.name"], "filters": ["planets.rn <= 3"]}))
    assert {r["planets.name"] for r in result.data} == {"Jupiter", "Saturn", "Earth"}


async def test_epoch_keeps_microseconds(oracle_native: SlayerQueryEngine) -> None:
    resp = await oracle_native.execute(SlayerQuery.model_validate({
        "population": "ep", "distinct_dimension_values": False,
        "dimensions": ["ep.id", {"field": "date_part('epoch', ep.ts)", "alias": "t"},
                       {"field": "date_part('epoch', ep.d)", "alias": "d"}],
    }))
    got = {int(r["ep.id"]): (float(r["t"]), float(r["d"])) for r in resp.data}
    assert got == {1: (0.999999, 86400.0), 2: (1704067201.5, -86400.0)}, resp.sql


_ESC_ROWS = [(1, "a\\'b", 10.0), (2, "plain", 20.0), (3, 'say "hi"', 30.0), (4, "back\\slash", 40.0)]


@pytest.fixture(scope="module")
def _oracle_esc_storage(oracle: _Server, tmp_path_factory):
    seed = [
        "CREATE TABLE esc (id NUMBER(10), status VARCHAR2(20), amount BINARY_DOUBLE)",
        insert_rows("esc", [f"({i}, {sql_literal(s)}, {a})" for i, s, a in _ESC_ROWS], dialect="oracle"),
    ]
    with _seeded_user(oracle, seed) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_esc")), ds, [SlayerDataset(
            name="esc", source="esc", data_source=_DS, filters=["status = '{v}'"],
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )])


class TestOracleModeAEscaping:
    @pytest.mark.parametrize("value,expected", [("a\\'b", 10.0), ('say "hi"', 30.0), ("back\\slash", 40.0)])
    async def test_value_matches_only_its_row(self, _oracle_esc_storage, value: str, expected: float) -> None:
        resp = await SlayerQueryEngine(storage=_oracle_esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "sum(esc.amount)"}], "variables": {"v": value},
        }))
        assert resp.row_count == 1
        assert float(resp.data[0]["esc.amount_sum"]) == expected

    async def test_breakout_attempt_matches_nothing(self, _oracle_esc_storage) -> None:
        resp = await SlayerQueryEngine(storage=_oracle_esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "count(esc.*)"}], "variables": {"v": "x' OR '1'='1"},
        }))
        assert int(resp.data[0]["esc._count"]) == 0


# ---------------------------------------------------------------------------
# Ingestion and the Oracle type map (spec: queries/time-of-day › Oracle intervals)
# ---------------------------------------------------------------------------

_INGEST_SEED = [
    "CREATE TABLE customers (id NUMBER(10) PRIMARY KEY, name VARCHAR2(50))",
    "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, customer_id NUMBER(19) REFERENCES customers(id), "
    "quantity NUMBER(5), amount BINARY_DOUBLE, ratio BINARY_FLOAT, weight FLOAT, price NUMBER(10, 2), "
    "plain_number NUMBER, status VARCHAR2(20), label NVARCHAR2(20), flag CHAR(1), notes CLOB, "
    "created_at TIMESTAMP(6), created_tz TIMESTAMP(6) WITH TIME ZONE, created_ltz TIMESTAMP(6) WITH LOCAL TIME ZONE, "
    "order_date DATE, opens_at INTERVAL DAY(0) TO SECOND(6), lasts INTERVAL DAY(9) TO SECOND(6), "
    "term INTERVAL YEAR TO MONTH, blob_col BLOB, raw_col RAW(16))",
    "COMMENT ON TABLE orders IS 'All orders'",
    "COMMENT ON COLUMN orders.amount IS 'Order amount'",
    "INSERT INTO customers VALUES (1, 'Acme')",
    "INSERT INTO orders VALUES (1, 1, 5, 100.0, 0.5, 1.5, 9.99, 7, 'completed', N'é', 'Y', 'long text', "
    "TIMESTAMP '2024-01-01 10:00:00', TIMESTAMP '2024-01-01 10:00:00 +00:00', TIMESTAMP '2024-01-01 10:00:00', "
    "DATE '2024-01-01', INTERVAL '0 09:30:00' DAY(0) TO SECOND(6), INTERVAL '2 00:00:00' DAY(9) TO SECOND(6), "
    "INTERVAL '1-2' YEAR TO MONTH, NULL, NULL)",
]
_INGEST_TYPES = {
    "id": DataType.INTEGER, "customer_id": DataType.INTEGER, "quantity": DataType.INTEGER,
    "amount": DataType.FLOAT, "ratio": DataType.FLOAT, "weight": DataType.FLOAT, "price": DataType.DECIMAL,
    "plain_number": DataType.DECIMAL, "status": DataType.STRING, "label": DataType.STRING, "flag": DataType.STRING,
    "notes": DataType.STRING, "created_at": DataType.DATETIME, "created_tz": DataType.DATETIME_TZ,
    "created_ltz": DataType.DATETIME_TZ, "order_date": DataType.DATETIME, "opens_at": DataType.TIME,
    "lasts": DataType.OPAQUE, "term": DataType.OPAQUE, "blob_col": DataType.OPAQUE, "raw_col": DataType.OPAQUE,
}


@pytest.fixture(scope="module")
def oracle_ingest_ds(oracle: _Server):
    with _seeded_user(oracle, _INGEST_SEED) as ds:
        yield ds


async def _stored_dumps(storage: YAMLStorage, *names: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for name in names:
        model = await storage.get_dataset(name)
        assert model is not None, name
        out[name] = model.model_dump()
    return out


#: (column, Oracle type, ingested type): design decision 11's rows, the boolean added per release.
_TYPE_MAP: list[tuple[str, str, DataType]] = [
    ("whole", "NUMBER(10, 0)", DataType.INTEGER), ("fixed", "NUMBER(10, 2)", DataType.DECIMAL),
    ("plain_number", "NUMBER", DataType.DECIMAL), ("dbl", "BINARY_DOUBLE", DataType.FLOAT),
    ("label", "VARCHAR2(20)", DataType.STRING), ("on_day", "DATE", DataType.DATETIME),
    ("ts", "TIMESTAMP(6)", DataType.DATETIME), ("tz", "TIMESTAMP(6) WITH TIME ZONE", DataType.DATETIME_TZ),
    ("opens", "INTERVAL DAY(0) TO SECOND(6)", DataType.TIME), ("lasts", "INTERVAL DAY(9) TO SECOND(6)", DataType.OPAQUE),
]


async def _the_dataset(storage: YAMLStorage, *, ds: DatasourceConfig, table: str) -> SlayerDataset:
    for name in await storage.list_datasets(data_source=ds.name):
        if name.lower() == table and (dataset := await storage.get_dataset(name, data_source=ds.name)):
            return dataset
    raise AssertionError(f"{table} was not ingested")


def _findings(entries: Iterable[Any], dataset: str) -> dict[str, tuple[str, str]]:
    """Field → (stored type, live type) of each type conflict validation reports on ``dataset``."""
    return {e["field"]: (e["stored_type"], e["live_type"]) for entry in entries
            if (e := entry.model_dump(mode="json")).get("dataset_name") == dataset and e.get("finding") == "retype"}


class TestOracleIngestion:
    def test_column_types(self, oracle_ingest_ds) -> None:
        columns = {c.name.lower(): c.datatype for c in _ingested(oracle_ingest_ds, "orders").fields}
        assert columns == _INGEST_TYPES

    def test_comments_imported(self, oracle_ingest_ds) -> None:
        orders = _ingested(oracle_ingest_ds, "orders")
        assert orders.description == "All orders"
        by_name = {c.name.lower(): c for c in orders.fields}
        assert by_name["amount"].description == "Order amount"
        assert by_name["status"].description is None

    def test_keys_and_joins_discovered(self, oracle_ingest_ds) -> None:
        orders = _ingested(oracle_ingest_ds, "orders")
        assert [k.lower() for k in orders.primary_key] == ["id"]
        assert [(r.to.lower(), [c.lower() for c in r.from_columns]) for r in orders.relationships] == [
            ("customers", ["customer_id"])]

    async def test_reingest_is_idempotent(self, oracle_ingest_ds, tmp_path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(oracle_ingest_ds)
        engine = SlayerQueryEngine(storage=storage)
        try:
            client = engine.client_for(oracle_ingest_ds)
            await ingest_datasource_idempotent(datasource=oracle_ingest_ds, storage=storage, client=client)
            names = await storage.list_datasets(data_source=oracle_ingest_ds.name)
            first = await _stored_dumps(storage, *names)
            await ingest_datasource_idempotent(datasource=oracle_ingest_ds, storage=storage, client=client)
            assert await _stored_dumps(storage, *names) == first
        finally:
            await engine.aclose()
            engine.close()

    async def test_an_ingested_interval_reads_as_a_time_of_day(self, oracle_ingest_ds, tmp_path) -> None:
        """Spec: queries/time-of-day › Oracle intervals."""
        orders = _ingested(oracle_ingest_ds, "orders")
        opens_at = next(f.name for f in orders.fields if f.name.lower() == "opens_at")
        storage = _storage(str(tmp_path), oracle_ingest_ds, [orders])
        resp = await SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
            "population": orders.name, "dimensions": [f"{orders.name}.{opens_at}"],
        }))
        assert [r[f"{orders.name}.{opens_at}"] for r in resp.data] == [time_of_day(9, 30)], resp.sql

    async def test_the_type_map_holds_through_drift_and_reingest(self, oracle: _Server, tmp_path) -> None:
        """Design decision 11; spec: queries/time-of-day › Database time-of-day columns ingest as Time."""
        flag_type, flag = ("BOOLEAN", DataType.BOOLEAN) if oracle.major >= 23 else ("NUMBER(1)", DataType.INTEGER)
        columns = [*_TYPE_MAP, ("flag", flag_type, flag)]
        seed = [f"CREATE TABLE typemap (id NUMBER(10) PRIMARY KEY, "
                f"{', '.join(f'{name} {sql_type}' for name, sql_type, _ in columns)})"]
        with _seeded_user(oracle, seed) as ds:
            storage = YAMLStorage(base_dir=str(tmp_path))
            await storage.save_datasource(ds)
            engine = SlayerQueryEngine(storage=storage)
            try:
                client = engine.client_for(ds)
                await ingest_datasource_idempotent(datasource=ds, storage=storage, client=client)
                dataset = await _the_dataset(storage, ds=ds, table="typemap")
                assert {f.name.lower(): f.datatype for f in dataset.fields} == {
                    "id": DataType.INTEGER, **{name: datatype for name, _, datatype in columns}}
                entries = await engine.validate_datasets(data_source=ds.name)
                assert [e for e in entries if e.model_dump(mode="json").get("dataset_name") == dataset.name] == []
                opens = next(f for f in dataset.fields if f.name.lower() == "opens")
                await storage.save_dataset(dataset.model_copy(update={"fields": [
                    f.model_copy(update={"datatype": DataType.DATETIME}) if f is opens else f for f in dataset.fields]}))
                found = _findings(await engine.validate_datasets(data_source=ds.name), dataset.name)
                assert found == {opens.name: ("DateTime", "Time")}, found
                await ingest_datasource_idempotent(datasource=ds, storage=storage, client=client)
                retyped = await _the_dataset(storage, ds=ds, table="typemap")
                assert next(f.datatype for f in retyped.fields if f.name == opens.name) is DataType.TIME
            finally:
                await engine.aclose()
                engine.close()

    def test_boolean_columns_ingest_as_boolean(self, oracle: _Server) -> None:
        if oracle.major < 23:
            pytest.skip("BOOLEAN columns exist from 23ai")
        seed = ["CREATE TABLE flags (id NUMBER(10), paid BOOLEAN)", "INSERT INTO flags VALUES (1, TRUE)"]
        with _seeded_user(oracle, seed) as ds:
            types = {c.name.lower(): c.datatype for c in _ingested(ds, "flags").fields}
        assert types == {"id": DataType.INTEGER, "paid": DataType.BOOLEAN}


# ---------------------------------------------------------------------------
# Exact decimals (spec: queries/exact-decimals)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_decimals(oracle: _Server, tmp_path_factory):
    seed = [
        "CREATE TABLE decimal_orders (id NUMBER(10), amount NUMBER(18, 2), short_amount NUMBER(16, 4))",
        insert_rows("decimal_orders", ["(1, 90071992547409.91, 900719925474.0992)", "(2, 0.02, 0.0001)"],
                    dialect="oracle"),
        *decimal_statements("oracle"),
    ]
    with _seeded_user(oracle, seed) as ds:
        ingested = _ingested(ds, "decimal_orders").model_copy(update={"name": "decimal_orders"})
        yield _storage(str(tmp_path_factory.mktemp("ora_decimal")), ds, [ingested, big_dataset(data_source=_DS)])


@pytest.mark.parametrize("measure,expected", [
    ("sum(decimal_orders.amount)", Decimal("90071992547409.93")),
    ("sum(decimal_orders.short_amount)", Decimal("900719925474.0993")),
])
async def test_decimal_sum_preserves_exact_value(_oracle_decimals, measure: str, expected: Decimal) -> None:
    result = await SlayerQueryEngine(storage=_oracle_decimals).execute(query=SlayerQuery.model_validate(
        {"population": "decimal_orders", "metrics": [{"metric": measure, "alias": "v"}]}))
    assert "BINARY_DOUBLE" not in (result.sql or "").upper(), result.sql
    assert isinstance(result.data[0]["v"], Decimal), result.data
    assert result.data[0]["v"] == expected


async def test_decimals_are_exact_oracle(_oracle_decimals) -> None:
    await check_decimal_scenarios(SlayerQueryEngine(storage=_oracle_decimals), dialect="oracle")


# ---------------------------------------------------------------------------
# Booleans: native from 23ai, 1 / 0 before (design decision 3)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_flags(oracle: _Server, tmp_path_factory):
    seed = ["CREATE TABLE flags (id NUMBER(10), paid NUMBER(1))",
            insert_rows("flags", ["(1, 1)", "(2, 0)", "(3, NULL)"], dialect="oracle")]
    with _seeded_user(oracle, seed) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_flags")), ds, [SlayerDataset(
            name="flags", source="flags", data_source=_DS, primary_key=["id"], fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="paid", datatype=DataType.BOOLEAN)])])


class TestOracleBooleans:
    async def test_a_boolean_field_over_a_number_reads_as_a_boolean(self, _oracle_flags) -> None:
        resp = await SlayerQueryEngine(storage=_oracle_flags).execute(SlayerQuery.model_validate({
            "population": "flags", "dimensions": ["flags.id", "flags.paid",
                                                  {"field": "flags.id > 1", "alias": "later"}]}))
        got = {int(r["flags.id"]): (r["flags.paid"], r["later"]) for r in resp.data}
        assert got == {1: (True, False), 2: (False, True), 3: (None, True)}, resp.sql
        assert all(type(v) is bool for row in got.values() for v in row if v is not None), got

    @pytest.mark.parametrize(("filt", "kept"), [("flags.paid", {1}), ("NOT flags.paid", {2}),
                                                ("flags.paid = TRUE", {1}), ("flags.paid IS NULL", {3})])
    async def test_a_boolean_field_filters(self, _oracle_flags, filt: str, kept: set[int]) -> None:
        resp = await SlayerQueryEngine(storage=_oracle_flags).execute(SlayerQuery.model_validate(
            {"population": "flags", "dimensions": ["flags.id"], "filters": [filt]}))
        assert {int(r["flags.id"]) for r in resp.data} == kept, resp.sql

    async def test_a_boolean_aggregate_input(self, _oracle_flags) -> None:
        resp = await SlayerQueryEngine(storage=_oracle_flags).execute(SlayerQuery.model_validate({
            "population": "flags", "metrics": [
                {"metric": "count(flags.*) FILTER (WHERE flags.paid)", "alias": "n"},
                {"metric": "count(flags.*) FILTER (WHERE NOT flags.paid)", "alias": "f"},
                {"metric": "sum(CAST(flags.paid AS INT))", "alias": "s"}]}))
        assert (int(resp.data[0]["n"]), int(resp.data[0]["f"]), int(resp.data[0]["s"])) == (1, 1, 1), resp.sql


# ---------------------------------------------------------------------------
# Statement timeout: the client cancels (spec: database/execution › Oracle timeout is enforced by the client;
# Oracle 18c discards a timed-out connection)
# ---------------------------------------------------------------------------



def _joined_count_sql(*, rows: int) -> str:
    """A count over 10 000 × ``rows`` joined rows: about 1.5 s per 1 000 ``rows`` on 18c XE."""
    return ("SELECT COUNT(*) AS n FROM (SELECT LEVEL a FROM dual CONNECT BY LEVEL <= 10000) x, "
            f"(SELECT LEVEL b FROM dual CONNECT BY LEVEL <= {rows}) y WHERE MOD(x.a * y.b, 7) = 3")


# About 20 s: well past the 1-second timeout, and bounded should no cancel arrive.
_SLOW_SQL = _joined_count_sql(rows=15000)
_CONNECT_LIMIT = 5


def _session_sid(client: SlayerSQLClient) -> int:
    (row,) = client.execute_sync("SELECT SYS_CONTEXT('USERENV', 'SID') AS sid FROM dual").rows
    return int(next(iter(row.values())))


def _round_trips(server: _Server, sid: int) -> int:
    ((value,),) = server.system_rows(
        "SELECT s.value FROM v$sesstat s JOIN v$statname n ON s.statistic# = n.statistic# "
        "WHERE n.name = 'SQL*Net roundtrips to/from client' AND s.sid = :sid", sid=sid)
    return int(value)


def _timeout_ds(server: _Server) -> DatasourceConfig:
    return server.datasource(name="ora_timeout", connect_timeout=_CONNECT_LIMIT)


def _assert_timed_out(exc: BaseException, *, ds: DatasourceConfig) -> None:
    assert isinstance(exc, StatementTimedOut), repr(exc)
    assert ds.name in str(exc), exc
    assert "1 second" in str(exc), exc


@pytest.mark.timeout(120)
class TestOracleStatementTimeout:
    def test_no_timeout_statement_is_sent(self, oracle: _Server) -> None:
        """A timed statement costs the server the round trips an untimed one does."""
        client = SlayerSQLClient(datasource=_timeout_ds(oracle))
        try:
            sid = _session_sid(client)
            before = _round_trips(oracle, sid)
            client.execute_sync("SELECT 1 AS x FROM dual")
            untimed = _round_trips(oracle, sid) - before
            before = _round_trips(oracle, sid)
            client.execute_sync("SELECT 2 AS x FROM dual", timeout_seconds=30)
            timed = _round_trips(oracle, sid) - before
            assert _session_sid(client) == sid
        finally:
            client.close()
        assert timed == untimed

    def test_timeout_cancels_the_statement_sync(self, oracle: _Server) -> None:
        if oracle.major < 21:
            pytest.skip("before 21c a timed-out statement discards its connection")
        ds = _timeout_ds(oracle)
        client = SlayerSQLClient(datasource=ds)
        try:
            sid = _session_sid(client)
            started = time.monotonic()
            with pytest.raises(StatementTimedOut) as info:
                client.execute_sync(_SLOW_SQL, timeout_seconds=1)
            elapsed = time.monotonic() - started
            _assert_timed_out(info.value, ds=ds)
            assert elapsed < 1 + _CONNECT_LIMIT, elapsed
            assert _session_sid(client) == sid
            assert client.execute_sync("SELECT 3 AS x FROM dual").rows == [{"x": 3}]
        finally:
            client.close()

    async def test_timeout_cancels_the_statement_async(self, oracle: _Server) -> None:
        if oracle.major < 21:
            pytest.skip("before 21c a timed-out statement discards its connection")
        ds = _timeout_ds(oracle)
        client = SlayerSQLClient(datasource=ds)
        try:
            started = time.monotonic()
            with pytest.raises(StatementTimedOut) as info:
                await client.execute(sql=_SLOW_SQL, timeout_seconds=1)
            elapsed = time.monotonic() - started
            _assert_timed_out(info.value, ds=ds)
            assert elapsed < 1 + _CONNECT_LIMIT, elapsed
            assert (await client.execute(sql="SELECT 3 AS x FROM dual")).rows == [{"x": 3}]
        finally:
            await client.aclose()
            client.close()

    def test_a_timed_out_18c_connection_is_discarded(self, oracle: _Server) -> None:
        if oracle.major >= 21:
            pytest.skip("21c and later acknowledge the cancel")
        ds = _timeout_ds(oracle)
        client = SlayerSQLClient(datasource=ds)
        try:
            sid = _session_sid(client)
            started = time.monotonic()
            with pytest.raises(StatementTimedOut) as info:
                client.execute_sync(_SLOW_SQL, timeout_seconds=1)
            elapsed = time.monotonic() - started
            _assert_timed_out(info.value, ds=ds)
            assert elapsed < 1 + _CONNECT_LIMIT + 2, elapsed
            assert _session_sid(client) != sid
            assert client.execute_sync("SELECT 3 AS x FROM dual").rows == [{"x": 3}]
        finally:
            client.close()

    def test_a_finished_statement_cancels_nothing(self, oracle: _Server) -> None:
        if oracle.major < 21:
            pytest.skip("covered by the discard scenario before 21c")
        client = SlayerSQLClient(datasource=_timeout_ds(oracle))
        try:
            client.execute_sync("SELECT 1 AS x FROM dual", timeout_seconds=1)
            started = time.monotonic()
            rows = client.execute_sync(_joined_count_sql(rows=3000), timeout_seconds=60).rows
        finally:
            client.close()
        assert rows == [{"n": 3_674_530}]
        assert time.monotonic() - started > 1


# ---------------------------------------------------------------------------
# Mode-B date functions (spec: queries/date-functions › Oracle month ends and seconds)
# ---------------------------------------------------------------------------

_DATE_CASES = matrix_cases()


@pytest.fixture(scope="module")
def _oracle_dates(oracle: _Server, tmp_path_factory):
    seed = [*server_seed_statements("oracle", today=datetime.now(timezone.utc).date()),
            "CREATE TABLE month_ends (id NUMBER(10), d DATE, ts TIMESTAMP(6))",
            "INSERT INTO month_ends VALUES (1, DATE '2024-01-31', TIMESTAMP '2024-01-15 10:30:45.9')",
            "CREATE TABLE week_days (id NUMBER(10), d DATE)",
            insert_rows("week_days", [f"({i}, DATE '2024-01-0{i}')" for i in range(1, 8)], dialect="oracle")]
    with _seeded_user(oracle, seed) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_dates")), ds, [
            *all_datasets(data_source=_DS),
            SlayerDataset(name="month_ends", source="month_ends", data_source=_DS, primary_key=["id"], fields=[
                DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="d", datatype=DataType.DATE),
                DatasetField(name="ts", datatype=DataType.DATETIME)]),
            SlayerDataset(name="week_days", source="week_days", data_source=_DS, primary_key=["id"], fields=[
                DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="d", datatype=DataType.DATE)]),
        ])


@pytest.fixture
def oracle_dates(_oracle_dates) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_oracle_dates)


async def _order_value(engine: SlayerQueryEngine, expr: str, *, order_id: int, population: str = "orders") -> Any:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": population, "dimensions": [f"{population}.id", {"field": expr, "alias": "v"}],
    }))
    return {int(r[f"{population}.id"]): r["v"] for r in resp.data}[order_id]


_TERRITORY = "SELECT value FROM nls_session_parameters WHERE parameter = 'NLS_TERRITORY'"


def _sunday_first(dbapi_connection: Any, _record: Any) -> None:
    """Every new session's territory is AMERICA, whose first day of the week is Sunday."""
    with dbapi_connection.cursor() as cur:
        cur.execute("ALTER SESSION SET NLS_TERRITORY = AMERICA")


class TestOracleDateFunctions:
    @pytest.mark.parametrize("case", _DATE_CASES, ids=[c.case_id for c in _DATE_CASES])
    async def test_matrix(self, oracle_dates: SlayerQueryEngine, case: DateCase) -> None:
        assert_case((await oracle_dates.execute(matrix_query(case))).data, case)

    async def test_scenarios(self, oracle_dates: SlayerQueryEngine) -> None:
        await check_server_scenarios(oracle_dates)

    @pytest.mark.parametrize("count,unit,expected", [
        (2, "hour", datetime(2024, 3, 1, 2, 0)),
        (-90, "minute", datetime(2024, 2, 29, 22, 30)),
        (30, "second", datetime(2024, 3, 1, 0, 0, 30)),
    ])
    async def test_sub_day_offset_of_a_date(
        self, oracle_dates: SlayerQueryEngine, count: int, unit: str, expected: datetime,
    ) -> None:
        expr = f"date_add(orders.order_date, {count}, '{unit}')"
        assert_value(await _order_value(oracle_dates, expr, order_id=1), expected, where=expr)

    async def test_iso_calendar_parts(self, oracle_dates: SlayerQueryEngine) -> None:
        """Order 4 is 2024-12-30, a Monday in ISO week 1 of 2025."""
        assert await _order_value(oracle_dates, "date_part('iso_year', orders.order_date)", order_id=4) == 2025
        assert await _order_value(oracle_dates, "date_part('day_of_week', orders.order_date)", order_id=4) == 1

    async def test_month_end_and_second_truncation(self, oracle_dates: SlayerQueryEngine) -> None:
        """Spec: queries/date-functions › Oracle month ends and seconds."""
        added = await _order_value(oracle_dates, "date_add(month_ends.d, 1, 'month')", order_id=1,
                                   population="month_ends")
        truncated = await _order_value(oracle_dates, "date_trunc('second', month_ends.ts)", order_id=1,
                                       population="month_ends")
        assert_value(added, date(2024, 2, 29), where="date_add month")
        assert_value(truncated, datetime(2024, 1, 15, 10, 30, 45), where="date_trunc second")

    async def test_iso_weekday_under_a_sunday_first_territory(self, _oracle_dates) -> None:
        """Design decision 20: 2024-01-01 (a Monday) … 2024-01-07 are 1 … 7 under ``NLS_TERRITORY = AMERICA``."""
        ds = await _oracle_dates.get_datasource(_DS)
        assert ds is not None
        engine = engine_factory.get_engine(ds)
        event.listen(engine, "connect", _sunday_first)
        try:
            engine.dispose()
            assert _values(ds, _TERRITORY) == ["AMERICA"]
            resp = await SlayerQueryEngine(storage=_oracle_dates).execute(SlayerQuery.model_validate({
                "population": "week_days", "distinct_dimension_values": False,
                "dimensions": ["week_days.id", {"field": "date_part('day_of_week', week_days.d)", "alias": "p"},
                               {"field": "EXTRACT(DAYOFWEEK FROM week_days.d)", "alias": "e"}]}))
        finally:
            event.remove(engine, "connect", _sunday_first)
        got = {int(r["week_days.id"]): (int(r["p"]), int(r["e"])) for r in resp.data}
        assert got == {i: (i, i) for i in range(1, 8)}, resp.sql

    async def test_hourly_time_dimension_keeps_the_hour(self, oracle_dates: SlayerQueryEngine) -> None:
        resp = await oracle_dates.execute(SlayerQuery.model_validate({
            "population": "dt", "dimensions": ["dt.id"], "time_dimensions": [{"field": "dt.t1", "granularity": "hour"}],
        }))
        buckets = {int(r["dt.id"]): r["dt.t1"] for r in resp.data}
        assert str(buckets[1])[:19] == "2024-01-31 23:00:00"
        assert str(buckets[4])[:19] == "2024-06-02 10:00:00"


# ---------------------------------------------------------------------------
# Time spine and custom granularities; one logical bucket type
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_spine(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, spine_statements("oracle")) as base:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("ora_spine")))
        for name, models in (("or", spine_datasets(data_source="or")), ("or_ts", spine_datasets_ts(data_source="or_ts"))):
            run_sync(storage.save_datasource(with_granularities(base, name=name)))
            for model in models:
                run_sync(storage.save_dataset(model))
        yield storage


async def test_time_spine_scenarios(_oracle_spine) -> None:
    await check_spine_all(SlayerQueryEngine(storage=_oracle_spine), data_source="or", ts_data_source="or_ts")


@pytest.fixture(scope="module")
def _oracle_logical_types(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, logical_type_statements("oracle")) as base:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("ora_logical_types")))
        run_sync(storage.save_datasource(logical_type_granularities(base, name="or_lt")))
        for model in logical_type_datasets(data_source="or_lt"):
            run_sync(storage.save_dataset(model))
        yield storage


class TestOracleLogicalTypes:
    async def test_bucket_matrix(self, _oracle_logical_types) -> None:
        await check_bucket_matrix(SlayerQueryEngine(storage=_oracle_logical_types), backend="oracle",
                                  data_source="or_lt")

    async def test_mixed_date_timestamp(self, _oracle_logical_types) -> None:
        await check_mixed(SlayerQueryEngine(storage=_oracle_logical_types), backend="oracle", data_source="or_lt")


@pytest.mark.parametrize(("op", "pair", "ids"), [
    ("IS NOT DISTINCT FROM", "pairs.a = pairs.b", [1, 5, 6]),
    ("IS DISTINCT FROM", "pairs.a = pairs.b", [2, 3, 4]),
    ("IS NOT DISTINCT FROM", "pairs.c = pairs.d", [6]),
])
async def test_null_safe_comparison_is_two_valued(oracle: _Server, tmp_path, op: str, pair: str, ids: list[int]) -> None:
    """Two-valued over NULLs; ``CHAR`` values compare blank-padded, as ``=`` does."""
    seed = ["CREATE TABLE pairs (id NUMBER(10), a NUMBER(10), b NUMBER(10), c CHAR(5), d CHAR(3))",
            insert_rows("pairs", ["(1, 1, 1, NULL, 'y')", "(2, 1, 2, NULL, 'y')", "(3, 1, NULL, NULL, 'y')",
                                  "(4, NULL, 1, NULL, 'y')", "(5, NULL, NULL, NULL, 'y')", "(6, 3, 3, 'x', 'x')"],
                        dialect="oracle")]
    left, right = pair.split(" = ")
    with _seeded_user(oracle, seed) as ds:
        storage = _storage(str(tmp_path), ds, [SlayerDataset(
            name="pairs", source="pairs", data_source=_DS, primary_key=["id"],
            fields=[DatasetField(name=c, expression=c, datatype=DataType.INTEGER) for c in ("id", "a", "b")]
            + [DatasetField(name=c, expression=c, datatype=DataType.STRING) for c in ("c", "d")],
        )])
        result = await SlayerQueryEngine(storage=storage).execute(query=SlayerQuery(
            population="pairs", dimensions=[QueryDimension(field="pairs.id")], filters=[f"{left} {op} {right}"],
            order=[OrderItem(field="pairs.id", direction="asc")],
        ))
    assert [int(r["pairs.id"]) for r in result.data] == ids


# ---------------------------------------------------------------------------
# Reserved words as unquoted aliases (sql §3.8)
# ---------------------------------------------------------------------------


def test_every_oracle_alias_failure_is_quoted(oracle: _Server) -> None:
    catalog = {word for (word,) in oracle.system_rows(ORACLE_KEYWORDS_SQL) if word}
    with _seeded_user(oracle, ["CREATE TABLE kw_probe (a NUMBER(10))"]) as ds:
        url = f"oracle+oracledb://{ds.username}:{_PASSWORD}@{oracle.host}:{oracle.port}/?service_name={oracle.service_name}"
        with disposable_engine(url) as engine:
            assert unquoted_alias_failures(
                dialect="oracle", words=keyword_universe(dialect_keywords("oracle"), catalog), table="kw_probe",
                column="a", fails=sa_statement_fails(engine), workers=8, alias_keyword="",
            ) == []


# ---------------------------------------------------------------------------
# Portable Mode-B library (spec: queries/scalar-functions › One meaning on every Tier-1 dialect; Oracle runs the
# library; Unicode code points on Oracle; Oracle has no empty string)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_dev2120(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, dev2120_table_statements(LIB, dialect="oracle")) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_dev2120")), ds, [lib_dataset(data_source=_DS)])


async def test_portable_library(_oracle_dev2120) -> None:
    await check_library(SlayerQueryEngine(storage=_oracle_dev2120), empty_is_null=True)


_TEXTS_SEED = [
    "CREATE TABLE texts (id NUMBER(10), name VARCHAR2(20), notes VARCHAR2(40), payload VARCHAR2(60), "
    "path VARCHAR2(20), code VARCHAR2(20))",
    insert_rows("texts", [
        "(1, '€é', 'paid on time late', '{\"a\": {\"b\": \"x\"}}', 'a/b/c', '12')",
        "(2, 'x', 'nothing', '{\"a\": 1}', 'q/r', 'x1')",
        "(3, '', 'late', '{}', 'z', '')",
        "(4, NULL, NULL, NULL, NULL, NULL)",
        "(5, 'x', 'paid', '{}', 'z', 'x')",
    ], dialect="oracle"),
]


@pytest.fixture(scope="module")
def _oracle_texts(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, _TEXTS_SEED) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_texts")), ds, [SlayerDataset(
            name="texts", source="texts", data_source=_DS, primary_key=["id"],
            fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                    *(DatasetField(name=n, datatype=DataType.STRING)
                      for n in ("name", "notes", "payload", "path", "code"))])])


async def _text_values(storage: YAMLStorage, *expressions: str, ids: Iterable[int] = (1,)) -> dict[int, tuple[Any, ...]]:
    resp = await SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "population": "texts", "distinct_dimension_values": False,
        "dimensions": ["texts.id", *({"field": e, "alias": f"v{i}"} for i, e in enumerate(expressions))],
        "filters": [f"texts.id IN ({', '.join(str(i) for i in ids)})"],
    }))
    return {int(r["texts.id"]): tuple(r[f"v{i}"] for i in range(len(expressions))) for r in resp.data}


class TestOracleText:
    async def test_unicode_code_points(self, _oracle_texts) -> None:
        """Spec: queries/scalar-functions › Unicode code points on Oracle."""
        got = await _text_values(_oracle_texts, "ascii(texts.name)", "chr(128512)")
        assert int(got[1][0]) == 8364
        assert got[1][1] == "\U0001F600"

    async def test_oracle_runs_the_library(self, _oracle_texts) -> None:
        """Spec: queries/scalar-functions › Oracle runs the library."""
        got = await _text_values(
            _oracle_texts, "regexp_extract(texts.notes, 'paid(.*)late', 1)", "json_value(texts.payload, '$.a.b')",
            "split_part(texts.path, '/', 2)", "TRY_CAST(texts.code AS INT)", ids=(1, 2))
        assert got[1][:3] == (" on time ", "x", "b")
        assert int(got[1][3]) == 12
        assert got[2] == (None, None, "r", None)

    async def test_concatenation(self, _oracle_texts) -> None:
        """Spec: Oracle has no empty string › Concatenation."""
        got = await _text_values(_oracle_texts, "'a' || NULL", "concat('a', NULL, 'b')", "concat_ws('-', 'a', NULL, 'b')")
        assert got[1] == (None, None, "a-b")

    async def test_an_empty_result_is_null(self, _oracle_texts) -> None:
        """Spec: Oracle has no empty string › An empty result is NULL."""
        got = await _text_values(_oracle_texts, "replace('aaa', 'a', '')", "split_part('a/b', '/', 9)",
                                 "length(replace('aaa', 'a', ''))")
        assert got[1] == (None, None, None)

    async def test_empty_and_null_group_together(self, _oracle_texts) -> None:
        """Spec: Oracle has no empty string › Empty and NULL group together (rows 3, 4 and 5)."""
        resp = await SlayerQueryEngine(storage=_oracle_texts).execute(SlayerQuery.model_validate({
            "population": "texts", "dimensions": ["texts.code"], "metrics": [{"metric": "count(texts.*)", "alias": "n"}],
            "filters": ["texts.id IN (3, 4, 5)"],
        }))
        assert {r["texts.code"]: int(r["n"]) for r in resp.data} == {None: 2, "x": 1}, resp.sql

    async def test_comparing_with_the_empty_string(self, _oracle_texts) -> None:
        """Spec: Oracle has no empty string › Comparing with the empty string."""
        resp = await SlayerQueryEngine(storage=_oracle_texts).execute(SlayerQuery.model_validate(
            {"population": "texts", "dimensions": ["texts.id"], "filters": ["texts.code = ''"]}))
        assert resp.data == [], resp.sql


# ---------------------------------------------------------------------------
# Time of day as INTERVAL DAY(0) TO SECOND(6) (spec: queries/time-of-day › Oracle interval)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_shifts(oracle: _Server, tmp_path_factory):
    seed = [
        "CREATE TABLE shifts (id NUMBER(10), starts_at INTERVAL DAY(0) TO SECOND(6), created_at TIMESTAMP(6))",
        insert_rows("shifts", [
            "(1, INTERVAL '0 09:30:00' DAY(0) TO SECOND(6), TIMESTAMP '2024-01-15 10:30:45.5')",
            "(2, INTERVAL '0 17:00:00.25' DAY(0) TO SECOND(6), NULL)", "(3, NULL, NULL)"], dialect="oracle"),
        "CREATE TABLE long_shifts (id NUMBER(10), starts_at INTERVAL DAY(2) TO SECOND(6))",
        insert_rows("long_shifts", ["(1, INTERVAL '1 01:00:00' DAY(2) TO SECOND(6))",
                                    "(2, INTERVAL '-0 01:30:00' DAY(2) TO SECOND(6))"], dialect="oracle"),
    ]
    with _seeded_user(oracle, seed) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_shifts")), ds, [
            SlayerDataset(name="shifts", source="shifts", data_source=_DS, primary_key=["id"], fields=[
                DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="starts_at", datatype=DataType.TIME),
                DatasetField(name="created_at", datatype=DataType.DATETIME)]),
            SlayerDataset(name="long_shifts", source="long_shifts", data_source=_DS, primary_key=["id"], fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="starts_at", datatype=DataType.TIME)]),
        ]), ds


def _shift_query(**fields: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "shifts", **fields})


async def _shift_value(engine: SlayerQueryEngine, expression: str) -> Any:
    resp = await engine.execute(_shift_query(dimensions=[{"field": expression, "alias": "v"}], filters=["shifts.id = 1"]))
    assert len(resp.data) == 1, resp.sql
    return resp.data[0]["v"]


class TestOracleTimeOfDay:
    async def test_an_interval_column_is_a_time_of_day(self, _oracle_shifts) -> None:
        engine = SlayerQueryEngine(storage=_oracle_shifts[0])
        rows = await engine.execute(_shift_query(dimensions=["shifts.id", "shifts.starts_at"]))
        ends = await engine.execute(_shift_query(metrics=[{"metric": "min(shifts.starts_at)", "alias": "lo"},
                                                          {"metric": "max(shifts.starts_at)", "alias": "hi"}]))
        late = await engine.execute(_shift_query(dimensions=["shifts.id"], filters=["shifts.starts_at >= '12:00'"]))
        got = {int(r["shifts.id"]): r["shifts.starts_at"] for r in rows.data}
        assert got == {1: time_of_day(9, 30), 2: time_of_day(17, 0, 0, 250000), 3: None}
        assert all(v is None or type(v) is time_of_day for v in got.values()), got
        assert ends.data == [{"lo": time_of_day(9, 30), "hi": time_of_day(17, 0, 0, 250000)}], ends.sql
        assert [int(r["shifts.id"]) for r in late.data] == [2]

    @pytest.mark.parametrize(("expression", "expected"), [
        ("TIME '10:30:00'", time_of_day(10, 30)), ("TIME '10:30:00.123456'", time_of_day(10, 30, 0, 123456)),
        ("CAST('10:30:00' AS TIME)", time_of_day(10, 30)), ("CAST('10:30' AS TIME)", time_of_day(10, 30)),
        ("TRY_CAST('10:30:00' AS TIME)", time_of_day(10, 30)), ("TRY_CAST('25:00:00' AS TIME)", None),
        ("TRY_CAST('bogus' AS TIME)", None), ("TRY_CAST('10:30' AS TIME)", time_of_day(10, 30)),
        ("CAST(shifts.created_at AS TIME)", time_of_day(10, 30, 45, 500000)),
        ("CAST(TIMESTAMP '2024-01-15 10:30:45' AS TIME)", time_of_day(10, 30, 45)),
        ("date_part('hour', TIME '10:30:00')", 10), ("date_part('hour', shifts.starts_at)", 9),
        ("EXTRACT(MINUTE FROM shifts.starts_at)", 30), ("CAST(shifts.starts_at AS VARCHAR)", "09:30:00"),
        ("CAST(TIME '10:30:00.5' AS VARCHAR)", "10:30:00.5"),
    ])
    async def test_a_construct(self, _oracle_shifts, expression: str, expected: Any) -> None:
        got = await _shift_value(SlayerQueryEngine(storage=_oracle_shifts[0]), expression)
        if isinstance(expected, int):
            assert int(got) == expected
            return
        assert type(got) is type(expected), (got, expected)
        assert got == expected

    async def test_the_clock(self, _oracle_shifts) -> None:
        before = datetime.now().time()
        resp = await SlayerQueryEngine(storage=_oracle_shifts[0]).execute(_shift_query(
            dimensions=[{"field": "current_time()", "alias": "fn"}], filters=["shifts.id = 1"]))
        after = datetime.now().time()
        [row] = resp.data
        assert type(row["fn"]) is time_of_day, row
        if before <= after:  # not across midnight
            assert before.replace(microsecond=0) <= row["fn"].replace(microsecond=0) <= after, (before, row, after)

    @pytest.mark.parametrize(("row", "stored"), [(1, "25:00:00"), (2, "-01:30:00")])
    async def test_a_stored_duration_fails_the_query(self, _oracle_shifts, row: int, stored: str) -> None:
        query = SlayerQuery.model_validate({
            "population": "long_shifts", "dimensions": ["long_shifts.starts_at"], "filters": [f"long_shifts.id = {row}"]})
        engine = SlayerQueryEngine(storage=_oracle_shifts[0])
        with pytest.raises(core_errors.SlayerError) as info:
            await engine.execute(query)
        assert "long_shifts.starts_at" in str(info.value)
        assert stored in str(info.value)

    def test_interval_columns_ingest_as_time(self, _oracle_shifts) -> None:
        types = {c.name.lower(): c.datatype for c in _ingested(_oracle_shifts[1], "shifts").fields}
        assert types["starts_at"] is DataType.TIME
        wide = {c.name.lower(): c.datatype for c in _ingested(_oracle_shifts[1], "long_shifts").fields}
        assert wide["starts_at"] is DataType.OPAQUE


# ---------------------------------------------------------------------------
# Time zones (spec: queries/time-zones › Executed on Oracle; Skipped and repeated times on Oracle)
# ---------------------------------------------------------------------------

_SESSION_ZONE = "Asia/Kolkata"
_TZ_TYPES = {"INT": "NUMBER(10)", "DOUBLE": "BINARY_DOUBLE", "TEXT": "VARCHAR2(64)", "DATE": "DATE",
             "TIMESTAMP": "TIMESTAMP(6)", "TIMESTAMPTZ": "TIMESTAMP(6) WITH TIME ZONE",
             "DECLARED_TIMESTAMP": "TIMESTAMP(6)"}


def _tz_literal(value: Any, *, kind: str) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return repr(value)
    if kind == "DATE":
        return f"DATE '{value}'"
    if kind == "TIMESTAMPTZ":
        return f"TIMESTAMP '{str(value).replace('+', ' +')}'"
    if kind in ("TIMESTAMP", "DECLARED_TIMESTAMP"):
        return f"TIMESTAMP '{value}'"
    return "'" + str(value).replace("'", "''") + "'"


def _tz_statements(table: TzTable) -> list[str]:
    columns = ", ".join(f"{c} {_TZ_TYPES[k]}" for c, k in table.columns)
    kinds = [k for _, k in table.columns]
    rows = ["(" + ", ".join(_tz_literal(v, kind=k) for v, k in zip(row, kinds)) + ")" for row in table.rows]
    return [f"CREATE TABLE {table.name} ({columns})", insert_rows(table.name, rows, dialect="oracle")]


@pytest.fixture(scope="module")
def _oracle_tz(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, [s for t in tz_tables() for s in _tz_statements(t)], name="shop") as ds:
        zoned = DatasourceConfig.model_validate({**ds.model_dump(), "time_zone": "UTC"})
        yield _storage(str(tmp_path_factory.mktemp("ora_tz")), zoned, tz_datasets())


@pytest.fixture
def oracle_tz(_oracle_tz, monkeypatch: pytest.MonkeyPatch, oracle: _Server) -> SlayerQueryEngine:
    """Every connection's session zone is ``Asia/Kolkata`` (the driver reads ``ORA_SDTZ``)."""
    monkeypatch.setenv("ORA_SDTZ", _SESSION_ZONE)
    engine_factory.reset_cache()
    conn = oracledb.connect(user=_USER, password=_PASSWORD, **oracle.target)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT SESSIONTIMEZONE FROM dual")
            assert cur.fetchone() == (_SESSION_ZONE,)
    finally:
        conn.close()
    return SlayerQueryEngine(storage=_oracle_tz)


class TestOracleTimeZones:
    @pytest.mark.parametrize("field", ["ordered_at", "paid_at"])
    async def test_local_day_bucket(self, oracle_tz: SlayerQueryEngine, field: str) -> None:
        resp = await oracle_tz.execute(tz_q(
            time_zone=NY, metrics=[tz_m("sum(orders.amount)", "s")],
            time_dimensions=[{"field": f"orders.{field}", "granularity": "day"}],
        ))
        got = {tz_day(r[f"orders.{field}"]): float(r["s"]) for r in resp.data}
        assert got == {tz_local(i, NY).date(): tz_amount(i) for i in TZ_ROWS}, resp.sql

    async def test_utc_timestamp_near_midnight_lands_in_the_local_day(self, oracle_tz: SlayerQueryEngine) -> None:
        resp = await oracle_tz.execute(tz_q(time_zone=NY, dimensions=["orders.id"],
                                            filters=["orders.ordered_at in '2024-12-31'"]))
        assert {int(r["orders.id"]) for r in resp.data} == {1}, resp.sql

    async def test_skipped_and_repeated_local_times(self, oracle_tz: SlayerQueryEngine) -> None:
        resp = await oracle_tz.execute(SlayerQuery.model_validate({
            "population": "dst", "time_zone": "UTC", "dimensions": ["dst.id", "dst.local_at"],
        }))
        got = {i: naive(v) for i, v in tz_by_id(resp, "dst.local_at", id_key="dst.id").items()}
        expected = {i: to_zone(naive(text), "UTC", source=NY) for i, text in DST_NAIVE.items()}
        assert got == expected, resp.sql
        assert {str(v) for v in got.values()} == {"2025-03-09 07:30:00", "2024-11-03 06:30:00"}

    async def test_a_25_hour_local_day(self, oracle_tz: SlayerQueryEngine) -> None:
        resp = await oracle_tz.execute(SlayerQuery.model_validate({
            "population": "hourly", "time_zone": NY, "metrics": [tz_m("count(hourly.*)", "n")],
            "time_dimensions": [{"field": "hourly.ts", "granularity": "day"}],
        }))
        got = {tz_day(r["hourly.ts"]): int(r["n"]) for r in resp.data}
        expected = Counter(to_zone(HOURLY_START + timedelta(hours=h), NY).date() for h in range(HOURLY_COUNT))
        assert got == dict(expected), resp.sql
        assert got[naive("2024-11-03").date()] == 25

    async def test_instants_return_without_a_zone(self, oracle_tz: SlayerQueryEngine) -> None:
        resp = await oracle_tz.execute(tz_q(time_zone=NY, dimensions=["orders.id", "orders.paid_at"]))
        assert all(naive(r["orders.paid_at"]) is not None for r in resp.data), resp.data


# ---------------------------------------------------------------------------
# Window functions (spec: queries/window-functions › The matrix; An orderless window on Oracle; Holistic window
# aggregates on Oracle; A frame Oracle 18c lacks)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_windows(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, window_statements("oracle")) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_windows")), ds, window_datasets(data_source=_DS))


@pytest.fixture
def oracle_windows(_oracle_windows) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_oracle_windows)


async def _windowed(engine: SlayerQueryEngine, expression: str) -> dict[int, Any]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "distinct_dimension_values": False,
        "dimensions": [{"field": "orders.id", "alias": "id"}, {"field": expression, "alias": "v"}]}))
    return {int(r["id"]): r["v"] for r in resp.data}


_REGIONS = {1: "EU", 2: "EU", 3: "EU", 4: "US", 5: "US", 6: "US", 7: "AS"}


class TestOracleWindows:
    @pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
    async def test_the_matrix(self, oracle_windows: SlayerQueryEngine, case: WindowCase) -> None:
        await check_case(oracle_windows, case)

    @pytest.mark.parametrize(("expression", "expected"), [
        ("RANK() OVER (PARTITION BY orders.region)", dict.fromkeys(_REGIONS, 1)),
        ("SUM(orders.amount) OVER (RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)", dict.fromkeys(_REGIONS, 280)),
        ("FIRST_VALUE(orders.region) OVER (PARTITION BY orders.region)", _REGIONS),
    ])
    async def test_an_orderless_window(self, oracle_windows: SlayerQueryEngine, expression: str,
                                       expected: dict[int, Any]) -> None:
        got = await _windowed(oracle_windows, expression)
        assert {k: (v if isinstance(v, str) else int(v)) for k, v in got.items()} == expected

    async def test_median_over_the_whole_table(self, oracle_windows: SlayerQueryEngine) -> None:
        got = await _windowed(oracle_windows, "MEDIAN(orders.amount) OVER ()")
        assert {k: float(v) for k, v in got.items()} == dict.fromkeys(_REGIONS, 40.0)

    async def test_an_ordered_count_distinct_window_is_refused(self, oracle_windows: SlayerQueryEngine) -> None:
        with pytest.raises(SlayerError) as info:
            await _windowed(oracle_windows, "COUNT(DISTINCT orders.region) OVER (ORDER BY orders.id)")
        message = str(info.value)
        assert "COUNT(DISTINCT" in message.upper(), message
        assert _DATABASE in message, message


# ---------------------------------------------------------------------------
# Lists, the list functions, collect and ARRAY_AGG stay refused at plan time (design decision 4)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_lists(oracle: _Server, tmp_path_factory):
    statements = [*contractors_statements(dialect="oracle"), *assignments_statements(dialect="oracle"),
                  *mixed_numbers_statements(dialect="oracle"), *array_agg_statements(dialect="oracle", table="ao")]
    with _seeded_user(oracle, statements) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_lists")), ds, [
            contractors_dataset(data_source=_DS), assignments_dataset(data_source=_DS),
            mixed_numbers_dataset(data_source=_DS), array_agg_orders(data_source=_DS, sql_table="ao")])


class TestOracleListsRefused:
    async def test_lists(self, _oracle_lists) -> None:
        await check_list_refusals(SlayerQueryEngine(storage=_oracle_lists), database=_DATABASE)

    async def test_mixed_numeric_lists(self, _oracle_lists) -> None:
        await check_mixed_numbers_refused(SlayerQueryEngine(storage=_oracle_lists), database=_DATABASE)

    async def test_array_agg(self, _oracle_lists) -> None:
        await check_array_agg_refused(SlayerQueryEngine(storage=_oracle_lists), database=_DATABASE)


# ---------------------------------------------------------------------------
# A warm statement costs one request (database §3.5)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("path", PATHS)
def test_warm_statement_costs_one_request(oracle: _Server, path: str) -> None:
    """The second and third markers cost one round trip each on a warm connection."""
    if not oracle.session_read_only:
        pytest.skip("before 23ai each transaction starts read-only, one statement each")
    client = SlayerSQLClient(oracle.datasource())
    first, *rest = (f"SELECT '{marker}' AS m FROM dual" for marker in MARKERS)

    async def run_async() -> int:
        try:
            await client.execute(first)
            sid_rows = (await client.execute("SELECT SYS_CONTEXT('USERENV', 'SID') AS sid FROM dual")).rows
            sid = int(next(iter(sid_rows[0].values())))
            before = _round_trips(oracle, sid)
            for statement in rest:
                await client.execute(statement)
            return _round_trips(oracle, sid) - before
        finally:
            await client.aclose()

    try:
        if path == "async":
            spent = asyncio.run(run_async())
        else:
            client.execute_sync(first)
            sid = _session_sid(client)
            before = _round_trips(oracle, sid)
            for statement in rest:
                client.execute_sync(statement)
            spent = _round_trips(oracle, sid) - before
    finally:
        client.close()
    assert spent == len(rest)


# ---------------------------------------------------------------------------
# A schema whose name holds a dot: a user named "sales.v1" (spec: database/client-contract, models/table-names)
# ---------------------------------------------------------------------------

_DOTTED_PASSWORD = "dotted_pw"


@pytest.fixture(scope="module")
def dotted_ds(oracle: _Server) -> Generator[DatasourceConfig]:
    """A user of its own default schema (no ``orders``) beside the user ``"sales.v1"``."""
    oracle.system_run([f'CREATE USER "sales.v1" IDENTIFIED BY {_DOTTED_PASSWORD} QUOTA UNLIMITED ON USERS',
                       'GRANT CREATE SESSION, CREATE TABLE, CREATE VIEW TO "sales.v1"'])
    _run_all(dotted_seed_statements(dialect="oracle"), user='"sales.v1"', password=_DOTTED_PASSWORD, **oracle.target)
    try:
        with _seeded_user(oracle, [], name="ora_dotted") as ds:
            oracle.system_run([f'GRANT SELECT ON "sales.v1".{t} TO {ds.username}'
                               for t in ("customers", "orders", "orders_v")])
            if not oracle.session_read_only:
                _await_read_only_reads(tables=['"sales.v1".orders', '"sales.v1".customers'], user=ds.username,
                                       password=_PASSWORD, **oracle.target)
            yield ds
    finally:
        engine_factory.reset_cache()
        with contextlib.suppress(Exception):
            oracle.system_run(['DROP USER "sales.v1" CASCADE'])


class TestOracleDottedSchema(DottedSchemaChecks):
    seed = Seed()


# ---------------------------------------------------------------------------
# JSON cells (spec: results/value-encoding); Oracle's JSON type exists from 21c and gives JSON null as NULL
# ---------------------------------------------------------------------------


def test_json_column_cells_are_the_servers_json_text(oracle: _Server) -> None:
    if oracle.major < 21:
        pytest.skip("the JSON type exists from 21c")
    check_json_cells(oracle.datasource(), "SELECT JSON('{\"a\":1}') AS o, CAST(NULL AS JSON) AS sn FROM dual",
                     json_null=False)


# ---------------------------------------------------------------------------
# Connect, ingest one schema, run one aggregate
# ---------------------------------------------------------------------------


async def test_oracle_runs_end_to_end(oracle: _Server) -> None:
    result = await ingest_and_aggregate(oracle.datasource(), table="orders", metric="sum({t}.amount)")
    assert result.field("orders", "status").datatype is DataType.STRING
    assert result.field("orders", "amount").datatype is DataType.DECIMAL
    assert float(result.value()) == pytest.approx(350.75)


def test_a_wrong_oracle_password_fails_cleanly(oracle: _Server) -> None:
    assert_fails_cleanly(oracle.datasource(name="ora_wrong", password="not-the-password"), probe="SELECT 1 FROM dual")


# ---------------------------------------------------------------------------
# Every transaction SLayer opens is read-only
# ---------------------------------------------------------------------------


def _insert(engine: sa.Engine) -> None:
    """A write; rolled back if it gets through, so the next probe sees the seeded rows."""
    with engine.connect() as conn:
        try:
            conn.exec_driver_sql("INSERT INTO orders (id, status, amount) VALUES (99, 'x', 1)")
        finally:
            conn.rollback()


def _insert_after_invalidate(engine: sa.Engine) -> None:
    with engine.connect() as conn:
        conn.exec_driver_sql("SELECT 1 FROM dual")
        conn.invalidate()
    _insert(engine)


def _read_only_error(server: _Server) -> str:
    return "ORA-28193" if server.session_read_only else "ORA-01456"


@pytest.mark.parametrize("write", [_insert, _insert_after_invalidate], ids=["fresh", "replacement"])
@pytest.mark.parametrize("form", ["fields", "connection_string"])
def test_oracle_refuses_writes(oracle: _Server, form: str, write: Any) -> None:
    ds = oracle.datasource() if form == "fields" else DatasourceConfig(
        name="ora_url", type="oracle", connection_string=oracle.url(),
    )
    engine = engine_factory.get_engine(ds)
    with pytest.raises(DBAPIError, match=_read_only_error(oracle)):
        write(engine)


def test_queries_still_run_on_a_read_only_engine(oracle: _Server) -> None:
    client = SlayerSQLClient(oracle.datasource())
    try:
        rows = client.execute_sync("SELECT COUNT(*) AS n FROM orders").rows
    finally:
        client.close()
    assert [{k.lower(): v for k, v in r.items()} for r in rows] == [{"n": 3}]


def _execute_count(server: _Server, sid: int) -> int:
    ((value,),) = server.system_rows(
        "SELECT s.value FROM v$sesstat s JOIN v$statname n ON s.statistic# = n.statistic# "
        "WHERE n.name = 'execute count' AND s.sid = :sid", sid=sid)
    return int(value)


def test_session_read_only_costs_no_statement(oracle: _Server) -> None:
    if not oracle.session_read_only:
        pytest.skip("this server starts each transaction read-only, one statement each")
    client = SlayerSQLClient(oracle.datasource())
    try:
        sid = _session_sid(client)
        before = _execute_count(oracle, sid)
        for n in range(3):
            client.execute_sync(f"SELECT {n} AS n FROM dual")
        after = _execute_count(oracle, sid)
    finally:
        client.close()
    assert after - before == 3


# ---------------------------------------------------------------------------
# schema_name is each connection's current schema
# ---------------------------------------------------------------------------


def _values(ds: DatasourceConfig, *statements: str) -> list[Any]:
    """The single value each of ``statements`` returns, run in order through one client."""
    client = SlayerSQLClient(ds)
    try:
        found = []
        for statement in statements:
            (row,) = client.execute_sync(statement).rows
            (value,) = row.values()
            found.append(value)
        return found
    finally:
        client.close()


def test_unqualified_names_resolve_in_the_schema(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name=_USER), "SELECT COUNT(*) AS n FROM orders") == [3]


def test_a_plain_name_is_read_as_oracle_reads_it(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name="slayer"), _CURRENT_SCHEMA) == ["SLAYER"]


def test_any_other_name_is_taken_as_written(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name=_QUOTED_SCHEMA), _CURRENT_SCHEMA) == [_QUOTED_SCHEMA]


@pytest.mark.parametrize("outer", ["dummy", '"1"'])
def test_an_outer_column_keeps_its_binding(oracle: _Server, outer: str) -> None:
    """Spec: sql/statement-assembly › An outer column keeps its binding on Oracle."""
    statement = f"SELECT (SELECT {outer}) AS r FROM (SELECT 'outer' AS {outer}) t"
    assert _values(oracle.datasource(), sqlglot.parse_one(statement, dialect="oracle").sql(dialect="oracle")) == ["outer"]


def test_the_engine_default_schema_is_the_one_oracle_sets(oracle: _Server) -> None:
    engine = engine_factory.get_engine(oracle.reader(schema_name=_FOLDED_SCHEMA))
    with engine.connect() as connection:
        default = sa.inspect(connection).default_schema_name
    assert default is not None
    assert engine.dialect.denormalize_name(default) == "STRAßE_1"


def test_the_schema_applies_with_a_connection_string(oracle: _Server) -> None:
    url = oracle.url(user=_READER, password=_READER_PASSWORD)
    ds = DatasourceConfig(name="ora_raw", type="oracle", connection_string=url, schema_name="slayer")
    assert _values(ds, _CURRENT_SCHEMA, "SELECT COUNT(*) AS n FROM orders") == ["SLAYER", 3]


async def test_ingestion_with_no_schema_given_uses_it(oracle: _Server) -> None:
    ds = oracle.reader(schema_name=_USER)
    result = await ingest_and_aggregate(ds, table="orders", metric="sum({t}.amount)")
    assert float(result.value()) == pytest.approx(350.75)
    client = SlayerSQLClient(ds)
    try:
        default = await client.default_schema()
    finally:
        await client.aclose()
        client.close()
    assert default is not None
    assert default.upper() == "SLAYER"


def test_a_reused_connection_keeps_the_schema(oracle: _Server) -> None:
    stray = f"ALTER SESSION SET CURRENT_SCHEMA = {_READER}"
    ds = oracle.reader(schema_name=_USER)
    client = SlayerSQLClient(ds)
    try:
        client.execute_sync(_CURRENT_SCHEMA)
        with pytest.raises(SqlClientError):
            client.execute_sync(stray)
        (row,) = client.execute_sync(_CURRENT_SCHEMA).rows
    finally:
        client.close()
    assert list(row.values()) == ["SLAYER"]
    pool = engine_factory.get_engine(ds).pool
    assert isinstance(pool, QueuePool)
    assert pool.checkedin() == 1


def test_a_schema_that_does_not_exist_fails_cleanly(oracle: _Server) -> None:
    ds = oracle.reader(name="ora_missing", schema_name="no_such_schema")
    client = SlayerSQLClient(ds)
    try:
        with pytest.raises(DatasourceFieldError) as raised:
            client.execute_sync("SELECT 1 FROM dual")
    finally:
        client.close()
    assert raised.value.fields == ["schema_name"]
    assert ds.name in str(raised.value)
    pool = engine_factory.get_engine(ds).pool
    assert isinstance(pool, QueuePool)
    assert pool.checkedout() == 0


def test_no_schema_set_keeps_the_users_own(oracle: _Server) -> None:
    assert _values(oracle.reader(), _CURRENT_SCHEMA) == [_READER.upper()]


# ---------------------------------------------------------------------------
# Oracle-maintained users (spec: models/ingest-scope)
# ---------------------------------------------------------------------------


async def _oracle_scope(ds: DatasourceConfig, *, requested: list[str] | None = None,
                        all_schemas: bool = False) -> IngestScope:
    client = SlayerSQLClient(ds)
    try:
        return await resolve_ingest_scope(client=client, requested=requested, all_schemas=all_schemas,
                                          datasource_schema=None)
    finally:
        await client.aclose()
        client.close()


async def _oracle_report(ds: DatasourceConfig, **scope: Any) -> IngestionScanReport:
    client = SlayerSQLClient(ds)
    try:
        return await ingest_datasource_report_async(ds, client=client, **scope)
    finally:
        await client.aclose()
        client.close()


async def test_all_schemas_lists_no_oracle_maintained_user(oracle: _Server) -> None:
    """Spec: models/ingest-scope › All schemas on Oracle lists no maintained user."""
    maintained = {row[0] for row in oracle.system_rows("SELECT username FROM all_users WHERE oracle_maintained = 'Y'")}
    assert {"SYS", "SYSTEM"} <= maintained
    ctx = SchemaContext(ds_type="oracle")
    scope = await _oracle_scope(oracle.datasource(), all_schemas=True)
    in_scope = {ctx.identity(ref.location)[1] for ref in scope.schemas}
    assert {_USER.upper(), _READER.upper(), _QUOTED_SCHEMA} <= in_scope
    assert not in_scope & maintained
    report = await _oracle_report(oracle.datasource(), all_schemas=True)
    owners = set()
    for dataset in report.datasets:
        table = dataset.source_table()
        assert table is not None
        location = sql_table_location(table, dialect=get_dialect("oracle")).schema_location
        owners.add(_USER.upper() if location is None else ctx.identity(location)[1])  # bare: the connection default
    assert _USER.upper() in owners
    assert not owners & maintained


async def test_a_requested_system_schema_is_skipped(oracle: _Server) -> None:
    """Spec: models/ingest-scope › A requested SYSTEM schema is skipped on Oracle."""
    report = await _oracle_report(oracle.datasource(), schemas=["SYSTEM"])
    assert report.datasets == []
    assert [s.token for s in report.skipped_schemas] == ["SYSTEM"]
    assert "never ingested" in report.skipped_schemas[0].reason


# ---------------------------------------------------------------------------
# A live name holding ``$`` (spec: models/table-names)
# ---------------------------------------------------------------------------

_DOLLAR = DollarSeed(sales="SALES", archive="ARCHIVE", dollar_schema="APP$DATA")


def _rows(table: str, n: int) -> list[str]:
    return [f"INSERT INTO {table} VALUES ({i})" for i in range(1, n + 1)]


_DOLLAR_TABLES = {f"{_DOLLAR.sales}.ORDERS$HIST": FOLDED_ROWS, f'{_DOLLAR.archive}."orders$hist"': EXACT_ROWS,
                  f'{_DOLLAR.sales}."_X"': UNDERSCORE_ROWS,
                  f"{_DOLLAR.dollar_schema}.{_DOLLAR.orders}": DOLLAR_SCHEMA_ROWS}
_DOLLAR_DDL = [
    *[f"CREATE USER {user} IDENTIFIED BY {_READER_PASSWORD} QUOTA UNLIMITED ON users"
      for user in (_DOLLAR.sales, _DOLLAR.archive, _DOLLAR.dollar_schema)],
    *[statement for table, n in _DOLLAR_TABLES.items()
      for statement in (f"CREATE TABLE {table} (id NUMBER(10) PRIMARY KEY)", *_rows(table, n),
                        f"GRANT SELECT ON {table} TO {_READER}")],
]


@pytest.fixture(scope="module")
def dollar_names(oracle: _Server) -> _Server:
    """``oracle`` whose users ``SALES``, ``ARCHIVE`` and ``APP$DATA`` hold ``_DOLLAR``'s tables, all readable by
    ``_READER``."""
    target = oracle.target
    oracle.system_run(_DOLLAR_DDL)
    _await_read_only_reads(tables=_DOLLAR_TABLES, user=_READER, password=_READER_PASSWORD, **target)
    return oracle


async def test_a_table_name_holding_a_dollar_sign(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A table name holding a dollar sign."""
    await check_dollar_table(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_quoted_lower_case_dollar_name_stays_exact(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A quoted lower-case name holding a dollar sign stays exact."""
    await check_quoted_dollar_name(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_schema_name_holding_a_dollar_sign(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A schema name holding a dollar sign."""
    await check_dollar_schema(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_name_oracle_reads_only_quoted(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A name Oracle reads only quoted."""
    await check_underscore_table(dollar_names.reader(), path=str(tmp_path), seed=_DOLLAR)


async def test_a_persisted_default_schema_holding_a_dollar_sign(dollar_names: _Server, tmp_path) -> None:
    """Spec: models/table-names › A persisted default schema holding a dollar sign."""
    ds = dollar_names.reader(schema_name=_DOLLAR.dollar_schema.lower())
    assert _values(ds, _CURRENT_SCHEMA) == [_DOLLAR.dollar_schema]
    await check_dollar_default_schema(ds, path=str(tmp_path), seed=_DOLLAR)


# ---------------------------------------------------------------------------
# Column names (spec: models/field-expressions, models/schema-drift)
# ---------------------------------------------------------------------------

_ColumnNames = tuple[DatasourceConfig, Callable[[str], None]]


@pytest.fixture(scope="module")
def column_names(oracle: _Server) -> Iterator[_ColumnNames]:
    """A datasource connected as a user owning ``column_names.DDL``'s tables, and a statement runner."""
    with _seeded_user(oracle, column_names_fixture.DDL) as ds:
        connect = {"user": ds.username, "password": _PASSWORD, **oracle.target}

        def run(statement: str) -> None:
            _run_all([statement], **connect)
            if not oracle.session_read_only:
                tables = [t for (t,) in oracle.system_rows("SELECT table_name FROM all_tables WHERE owner = :o",
                                                           o=ds.username)]
                _await_read_only_reads(tables=tables, **connect)

        yield ds, run


async def test_a_folded_dollar_column_reads_its_column(column_names: _ColumnNames, tmp_path) -> None:
    """Spec: models/field-expressions › A folded name holding a dollar sign; › A dollar-sign column is ingested."""
    await column_names_fixture.check_dollar_columns(column_names[0], path=str(tmp_path))


async def test_a_folded_column_and_its_quoted_twin(column_names: _ColumnNames, tmp_path) -> None:
    """Spec: models/field-expressions › A folded name and its quoted twin."""
    await column_names_fixture.check_folded_and_quoted_twin(column_names[0], path=str(tmp_path))


async def test_a_lone_quoted_lower_case_column_stays_exact(column_names: _ColumnNames, tmp_path) -> None:
    """Spec: models/field-expressions › A lone quoted lower-case name stays exact."""
    await column_names_fixture.check_lone_quoted_name(column_names[0], path=str(tmp_path))


async def test_a_column_with_a_space_is_summed(column_names: _ColumnNames, tmp_path) -> None:
    """Spec: models/field-expressions › A field reads its own column the same way in every position."""
    await column_names_fixture.check_unit_price_column(column_names[0], path=str(tmp_path))


async def test_keys_on_a_quoted_twin_key_its_field(column_names: _ColumnNames, tmp_path) -> None:
    """Spec: models/field-expressions › Every writer stores a field that reads back as its live column."""
    await column_names_fixture.check_keyed_quoted_twin(column_names[0], path=str(tmp_path))


async def test_adding_a_quoted_twin_column(column_names: _ColumnNames, tmp_path) -> None:
    """Spec: models/schema-drift › Adding a quoted twin."""
    ds, run = column_names
    await column_names_fixture.check_added_quoted_twin(ds, path=str(tmp_path), run=run)


# ---------------------------------------------------------------------------
# Shapes whose SQL holds SLayer's minted `_`-leading names
# ---------------------------------------------------------------------------


async def _run_query(ds: DatasourceConfig, query: Any) -> list[dict[str, Any]]:
    """Ingest ``orders`` and ``customers`` of ``ds``, then run ``query``; its rows."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(ds)
        engine = SlayerQueryEngine(storage=storage)
        try:
            await ingest_datasource_idempotent(datasource=ds, storage=storage, client=engine.client_for(ds),
                                               include_tables=["orders", "customers"])
            return list((await engine.execute(query=query)).data)
        finally:
            await engine.aclose()
            engine.close()


# shape → (query, result columns, expected rows in order)
_MINTED_SHAPES: dict[str, tuple[Any, tuple[str, ...], list[tuple[Any, ...]]]] = {
    "window": ({
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "m"}],
        "order": [{"field": "max(ROW_NUMBER() OVER (ORDER BY orders.amount))", "direction": "desc"}],
    }, ("orders.status", "m"), [("paid", 300.75), ("open", 50.0)]),
    "semi_join": ({
        "population": "orders", "metrics": [{"metric": "count(customers.id)", "alias": "m"}],
        "filters": ["orders.status = 'paid'", "customers.region = 'EU'"],
    }, ("m",), [(1,)]),
    "stages": ([
        {"name": "s1", "population": "orders", "dimensions": ["orders.status"],
         "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]},
        {"population": "s1", "metrics": [{"metric": "max(s1.total)", "alias": "m"}]},
    ], ("m",), [(300.75,)]),
    "first": ({
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "first(orders.amount, orders.ordered_at)", "alias": "m"}],
        "order": [{"field": "orders.status"}],
    }, ("orders.status", "m"), [("open", 50.0), ("paid", 200.5)]),
}


@pytest.mark.parametrize("shape", sorted(_MINTED_SHAPES))
async def test_minted_names_run_on_oracle(oracle: _Server, shape: str) -> None:
    """Spec: sql/statement-assembly › An emitted identifier is one the database reads."""
    query, columns, expected = _MINTED_SHAPES[shape]
    query = [SlayerQuery.model_validate(q) for q in query] if isinstance(query, list) else SlayerQuery.model_validate(query)
    rows = await _run_query(oracle.datasource(name=f"ora_{shape}"), query)
    got = [tuple(float(r[c]) if c == "m" else r[c] for c in columns) for r in rows]
    assert got == [tuple(pytest.approx(v) if isinstance(v, float) else v for v in row) for row in expected]


# --------------------------------------------------------------------------- #
# Reflected nullability and enforced_not_null (models/fk-ingestion)
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def non_null_ds(oracle: _Server) -> Iterator[DatasourceConfig]:
    with _seeded_user(oracle, [non_null_ddl("nn_people", text="VARCHAR2(64)", integer="NUMBER(10)")]) as ds:
        yield ds


class TestOracleNonNullIngestion(NonNullIngestionChecks):
    pass


# ---------------------------------------------------------------------------
# Conditioned relationships (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › The
# boundary instant)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _oracle_conditioned(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, conditioned_statements("oracle")) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_conditioned")), ds, conditioned_datasets(data_source=_DS))


class TestOracleConditionedRelationships:
    async def test_tier_at_sale_tier_now_and_as_of(self, _oracle_conditioned) -> None:
        await check_tiers(SlayerQueryEngine(storage=_oracle_conditioned))

    async def test_a_joined_alias_hop_into_a_query_backed_dataset(self, _oracle_conditioned) -> None:
        await check_query_backed_hop(SlayerQueryEngine(storage=_oracle_conditioned))

    async def test_the_boundary_instant_joins_no_version(self, _oracle_conditioned) -> None:
        await check_boundary(SlayerQueryEngine(storage=_oracle_conditioned))

    async def test_the_level_in_effect_at_a_step(self, _oracle_conditioned) -> None:
        await check_points(SlayerQueryEngine(storage=_oracle_conditioned))

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _oracle_to_many(oracle: _Server, tmp_path_factory):
    with _seeded_user(oracle, to_many_statements("oracle")) as ds:
        yield _storage(str(tmp_path_factory.mktemp("ora_to_many")), ds, to_many_datasets(data_source=_DS))


class TestOracleToManyRestrictions:
    @pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
    async def test_a_restriction_across_a_to_many_relationship(self, _oracle_to_many, name: str) -> None:
        await run_scenario(SlayerQueryEngine(storage=_oracle_to_many), name)


@pytest.mark.parametrize("territory", ["AMERICA", "GERMANY"])  # the week starts on Sunday, on Monday
@pytest.mark.parametrize(("value", "week"), [
    ("DATE '2024-01-06'", "2023-12-31 SUN 00:00:00"),
    ("TIMESTAMP '2024-01-07 13:45:12.345678'", "2024-01-07 SUN 00:00:00"),
], ids=["date", "timestamp"])
def test_a_sunday_week_truncation_reads_the_same_in_any_territory(
        oracle: _Server, territory: str, value: str, week: str) -> None:
    """Spec: compatibility/sqlglot-releases › Emitted SQL does not depend on the sqlglot release."""
    trunc = exp.DateTrunc(this=sqlglot.parse_one(value, read="oracle"), unit=exp.WeekStart(this=exp.var("SUNDAY")))
    sql = f"SELECT TO_CHAR({trunc.sql(dialect='oracle')}, 'YYYY-MM-DD DY HH24:MI:SS') FROM dual"
    conn = oracle.system_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f"ALTER SESSION SET NLS_TERRITORY = {territory}")
            cur.execute("ALTER SESSION SET NLS_DATE_LANGUAGE = AMERICAN")
            cur.execute(sql)
            assert cur.fetchall() == [(week,)]
    finally:
        conn.close()
