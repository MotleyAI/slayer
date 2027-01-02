"""Live Spark Thrift server suite, run once per server version: every check the Tier-1 suites run, plus a server
over TLS with a private CA and one signing in through LDAP.

Skipped when ``testcontainers`` or impyla is missing, or Docker is unreachable; a failure where the live
environment is required. Hive has no primary or foreign keys, so relationships are hand-declared.
"""

from __future__ import annotations

import contextlib
import math
import re
import statistics
import tempfile
import time as clock
import uuid
from collections.abc import Generator, Iterable, Iterator
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12
from sqlglot import exp

from slayer.async_utils import run_sync
from slayer.core import errors as core_errors
from slayer.core.enums import DataType, TimeGranularity
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient, get_result_column_types_sync, render_type_probe
from slayer.database.errors import SqlClientError, StatementTimedOut, WriteStatementRefused
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.live_schema.schema_drift import IdempotentIngestResult, validate_datasource
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import TableLocation
from slayer.storage.yaml_storage import YAMLStorage
from tests._array_agg_fixtures import body as array_agg_body
from tests._array_agg_fixtures import check_array_agg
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
)
from tests._dev2000_fixtures import (
    DS as TZ_DS,
    NY as TZ_NY,
    ROWS as TZ_ROWS,
    amount as tz_amount,
    day as tz_day,
    instant_typing_queries,
    local as tz_local,
    marks_dataset as tz_marks_dataset,
    naive as tz_naive,
    orders_dataset as tz_orders_dataset,
    orders_naive_instant_dataset,
    row_values,
    spark_statements as tz_statements,
    to_zone as tz_to_zone,
)
from tests._dev2015_fixtures import m as spine_metric, spine_query
from tests._dev2018_fixtures import (
    check_bucket_matrix,
    check_mixed,
    server_datasets as logical_type_datasets,
    server_statements as logical_type_statements,
    with_granularities as logical_type_granularities,
)
from tests._dev2101_fixtures import (
    check_filtered_aggregations,
    check_null_ordering,
    check_server_forms,
    check_try_cast,
    dev2101_datasets,
    spark_statements as dev2101_statements,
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
from tests._exact_decimal_fixtures import SUM_AMOUNT, big_dataset, check_decimal_scenarios, decimal_statements
from tests._list_mixed_numbers import check_mixed_numbers, mixed_numbers_dataset, mixed_numbers_statements
from tests._non_null_ingestion import NonNullIngestionChecks, NonNullSeed, non_null_ddl
from tests._reserved_alias_probe import SPARK_KEYWORDS, keyword_universe, unquoted_alias_failures
from tests._tier2_connect import Pki, make_pki
from tests.integration import _dev2458_matrix as dev2458
from tests.integration._consecutive_periods_calendar import (
    CALENDAR_CASES,
    assert_calendar_streak,
    seed_statements,
    streak_dataset,
)
from tests.integration._dev2015_server import (
    check_all,
    server_datasets,
    server_datasets_ts,
    server_statements,
    with_granularities,
)
from tests.integration._live_env import skip_unavailable
from tests.integration._one_request import PATHS, assert_one_request_each, run_three
from tests.integration._spark_container import IMPORT_ERROR as _SPARK_IMPORT_ERROR
from tests.integration._spark_container import PORT as _PORT
from tests.integration._spark_container import Server
from tests.integration._spark_container import images as _images
from tests.integration._spark_container import run as _run
from tests.integration._spark_container import started as _started
from tests.integration._spark_container import thrift_server as _thrift_server
from tests.integration._spark_container import version as _version
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

try:
    import docker
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.network import Network
    from testcontainers.core.waiting_utils import wait_for_logs
except ImportError as _missing:  # reported by ``_live_environment``, so a required environment fails the run
    _IMPORT_ERROR: ImportError | None = _missing
else:
    _IMPORT_ERROR = _SPARK_IMPORT_ERROR

pytestmark = pytest.mark.integration

_LDAP_IMAGE = "osixia/openldap:1.5.0"
_LDAP_PASSWORD = "ldap_admin_pw"
_KEYSTORE = "/opt/spark/conf/keystore.p12"
_KEYSTORE_PASSWORD = "changeit"
_DS = "spark_live"
_SESSION_ZONE = "Asia/Kolkata"
_TIMEOUT_SETTING = "spark.sql.thriftServer.queryTimeout"
_AMOUNTS = [100.0, 200.0, 50.0, 150.0, 75.0, 300.0]
_CUSTOMER_IDS = [1.0, 1.0, 2.0, 2.0, 3.0, 3.0]

_SEED = [
    "CREATE DATABASE IF NOT EXISTS slayer",
    "CREATE TABLE slayer.orders (id BIGINT, status STRING, amount DECIMAL(12,2)) USING parquet",
    "INSERT INTO slayer.orders VALUES (1, 'paid', 100.25), (2, 'paid', 200.50), (3, 'open', 50.00)",
    "CREATE DATABASE IF NOT EXISTS INFORMATION_SCHEMA",
    "CREATE TABLE information_schema.events (id BIGINT, kind STRING, amount DECIMAL(12,2)) USING parquet",
    "INSERT INTO information_schema.events VALUES (1, 'click', 10.00), (2, 'view', 5.50)",
]


# ---------------------------------------------------------------------------
# Servers, databases, datasources
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module", autouse=True)
def _live_environment() -> None:
    if _IMPORT_ERROR is not None:
        skip_unavailable(f"the Spark suite needs testcontainers and impyla: {_IMPORT_ERROR}")
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        skip_unavailable(f"Docker not available: {exc}")


@pytest.fixture(scope="module", params=_images(), ids=_version)
def spark_image(request: pytest.FixtureRequest, _live_environment: None) -> str:
    return request.param


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture(scope="module")
def spark_container(spark_image: str) -> Iterator[DockerContainer]:
    with _thrift_server(spark_image) as container:
        _run(_started(container), _SEED)
        yield container


@pytest.fixture(scope="module")
def spark_server(spark_container: DockerContainer) -> Server:
    return spark_container.get_container_host_ip(), int(spark_container.get_exposed_port(_PORT))


def _submitted(container: DockerContainer) -> list[str]:
    """Every statement the Thrift server was sent, in order, from its log."""
    log = b"".join(container.get_logs()).decode(errors="replace")
    return re.findall(r"Submitting query '(.*?)' with [0-9a-f-]{36}", log, flags=re.DOTALL)


@contextlib.contextmanager
def _seeded_database(server: Server, statements: Iterable[str]) -> Generator[str]:
    name = f"test_{uuid.uuid4().hex[:12]}"
    _run(server, [f"CREATE DATABASE {name}"])
    try:
        _run(server, statements, database=name)
        yield name
    finally:
        engine_factory.reset_cache()
        _run(server, [f"DROP DATABASE {name} CASCADE"])


def _datasource(host: str, port: int, *, name: str = _DS, **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=name, **{"type": "spark", "host": host, "port": port, "username": "slayer", **overrides})


def _storage(base_dir: str, datasource: DatasourceConfig, datasets: Iterable[SlayerDataset]) -> YAMLStorage:
    storage = YAMLStorage(base_dir=base_dir)
    run_sync(storage.save_datasource(datasource))
    for model in datasets:
        run_sync(storage.save_dataset(model))
    return storage


def _native(expression: str) -> ExpressionObject:
    return ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SPARK", expression=expression)])


def _literal(text: str) -> str:
    """A Spark string literal: backslash escapes, the one spelling both server lines read alike."""
    return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"


# ---------------------------------------------------------------------------
# Connect, ingest one schema, run one aggregate
# ---------------------------------------------------------------------------


async def test_spark_runs_end_to_end(spark_server: Server) -> None:
    ds = _datasource(*spark_server, schema_name="slayer")
    result = await ingest_and_aggregate(ds, table="orders", metric="sum({t}.amount)", schema="slayer")
    assert set(result.datasets) == {"orders"}
    assert result.field("orders", "status").datatype is DataType.STRING
    assert result.field("orders", "amount").datatype is DataType.DECIMAL
    assert float(result.value()) == pytest.approx(350.75)


# ---------------------------------------------------------------------------
# Names: no system database; database and table names compare lower-cased (spec: models/ingest-scope,
# models/table-names)
# ---------------------------------------------------------------------------


class _Ingested:
    """One ingest pass: its result, the datasets by ``sql_table``, and one aggregate per queried dataset."""

    def __init__(self, result: IdempotentIngestResult, datasets: dict[str, SlayerDataset], sums: dict[str, Any]):
        self.result = result
        self.datasets = datasets
        self.sums = sums


async def _ingest_scope(ds: DatasourceConfig, *, sum_of: tuple[str, ...] = (), **scope: Any) -> _Ingested:
    """Ingest ``ds`` with ``scope`` (``schemas`` / ``all_schemas``), then ``sum(amount)`` over each ``sum_of`` table."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(ds)
        engine = SlayerQueryEngine(storage=storage)
        try:
            result = await ingest_datasource_idempotent(datasource=ds, storage=storage, client=engine.client_for(ds),
                                                        **scope)
            stored = [d for n in await storage.list_datasets(data_source=ds.name)
                      if (d := await storage.get_dataset(n, data_source=ds.name))]
            datasets = {src: d for d in stored if (src := d.source_table())}
            sums: dict[str, Any] = {}
            for table in sum_of:
                name = datasets[table].name
                rows = (await engine.execute(query=SlayerQuery.model_validate({
                    "population": name, "metrics": [{"metric": f"sum({name}.amount)"}]}))).data
                ((sums[table],),) = [tuple(row.values()) for row in rows]
        finally:
            await engine.aclose()
            engine.close()
    return _Ingested(result=result, datasets=datasets, sums=sums)


def _types(dataset: SlayerDataset) -> dict[str, DataType | None]:
    return {f.name.lower(): f.datatype for f in dataset.fields}


_EVENTS = "information_schema.events"
_EVENTS_TYPES = {"id": DataType.INTEGER, "kind": DataType.STRING, "amount": DataType.DECIMAL}


async def test_all_schemas_ingests_a_user_information_schema(spark_server: Server) -> None:
    """Spec: models/ingest-scope › A Spark user database named information_schema is ingested."""
    ingested = await _ingest_scope(_datasource(*spark_server, schema_name="default"), all_schemas=True,
                                   sum_of=(_EVENTS,))
    assert {_EVENTS, "slayer.orders"} <= set(ingested.datasets)
    assert _types(ingested.datasets[_EVENTS]) == _EVENTS_TYPES
    assert ingested.result.skipped_schemas == []
    assert float(ingested.sums[_EVENTS]) == pytest.approx(15.50)


@pytest.mark.parametrize("requested", ["information_schema", "INFORMATION_SCHEMA"])
async def test_a_requested_information_schema_is_ingested(spark_server: Server, requested: str) -> None:
    """Spec: models/ingest-scope › A Spark user database named information_schema is ingested."""
    ingested = await _ingest_scope(_datasource(*spark_server, schema_name="slayer"), schemas=[requested],
                                   sum_of=(_EVENTS,))
    assert set(ingested.datasets) == {_EVENTS}
    assert _types(ingested.datasets[_EVENTS]) == _EVENTS_TYPES
    assert ingested.result.skipped_schemas == []
    assert float(ingested.sums[_EVENTS]) == pytest.approx(15.50)


async def test_a_request_in_another_case_is_the_listed_database(spark_server: Server) -> None:
    """Spec: models/table-names › A request in another case on Spark."""
    ingested = await _ingest_scope(_datasource(*spark_server, schema_name="default"), schemas=["SLAYER"])
    assert set(ingested.datasets) == {"slayer.orders"}
    assert ingested.result.skipped_schemas == []


def _field(name: str, datatype: DataType) -> DatasetField:
    return DatasetField(name=name, expression=name, datatype=datatype)


async def _drift(ds: DatasourceConfig, datasets: list[SlayerDataset]) -> list[Any]:
    client = SlayerSQLClient(datasource=ds)
    try:
        return await validate_datasource(datasource=ds, datasets=datasets, client=client)
    finally:
        await client.aclose()
        client.close()


async def test_the_drift_check_reads_a_default_named_information_schema(spark_server: Server) -> None:
    """Spec: models/ingest-scope › The drift check reads a Spark default database named information_schema."""
    ds = _datasource(*spark_server, schema_name="information_schema")
    events = SlayerDataset(name="events", source="events", data_source=ds.name, fields=[
        _field("id", DataType.INTEGER), _field("kind", DataType.STRING), _field("amount", DataType.DECIMAL)])
    ghost = SlayerDataset(name="events_ghost", source="events", data_source=ds.name, fields=[
        _field("id", DataType.INTEGER), _field("ghost", DataType.STRING)])
    entries = await _drift(ds, [events, ghost])
    assert [(e.dataset_name, e.tool, e.remove.fields) for e in entries] == [
        ("events_ghost", "edit_dataset", ["ghost"])]


async def test_a_case_differing_stored_table_name(spark_server: Server) -> None:
    """Spec: models/table-names › A case-differing stored table name on Spark."""
    ds = _datasource(*spark_server, name="spark_case", schema_name="default")
    orders = SlayerDataset(name="orders", source='"SLAYER"."ORDERS"', data_source=ds.name, fields=[
        _field("id", DataType.INTEGER), _field("status", DataType.STRING), _field("amount", DataType.DECIMAL)])
    assert await _drift(ds, [orders]) == []
    client = SlayerSQLClient(datasource=ds)
    try:
        with engine_factory.get_engine(ds).connect() as conn:
            assert not client._absent(conn, TableLocation(name="ORDERS", schema_name="SLAYER"))
    finally:
        client.close()


# ---------------------------------------------------------------------------
# Base orders / customers
# ---------------------------------------------------------------------------


def _orders_rows(rows: Iterable[tuple[int, str, float, int, str]]) -> str:
    return ", ".join(
        f"({i}, '{status}', {amount}, {customer}, TIMESTAMP_NTZ '{ts}', DATE '{ts[:10]}')"
        for i, status, amount, customer, ts in rows
    )


_ORDERS_DDL = ("CREATE TABLE orders (id INT, status STRING, amount DOUBLE, customer_id INT, "
               "created_at TIMESTAMP_NTZ, created_on DATE) USING parquet")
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
    "CREATE TABLE customers (id INT, name STRING, region STRING) USING parquet",
    _ORDERS_DDL,
    "INSERT INTO customers VALUES (1, 'Acme Corp', 'US'), (2, 'Globex', 'EU'), (3, 'Initech', 'US')",
    f"INSERT INTO orders VALUES {_orders_rows(_BASE_ORDERS)}",
    "CREATE TABLE pct_amounts (id INT, amount DOUBLE) USING parquet",
    "INSERT INTO pct_amounts VALUES " + ", ".join(f"({i}, {a})" for i, a in enumerate(_PCT_AMOUNTS, start=1)),
    "CREATE TABLE refunds (id INT, order_id INT, amount DOUBLE) USING parquet",
    "INSERT INTO refunds VALUES (1, 1, 10.0), (2, 2, 20.0)",
    *seed_statements(
        timestamp_type="TIMESTAMP_NTZ", int_type="INT", text_type="STRING", float_type="DOUBLE",
        typed_temporals=True, table_options="USING parquet",
    ),
]


def _base_datasets() -> list[SlayerDataset]:
    return [
        SlayerDataset(
            name="orders", source="orders", primary_key=["id"], data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
                DatasetField(name="customer_id", expression="customer_id", datatype=DataType.FLOAT),
                DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                DatasetField(name="created_on", expression="created_on", datatype=DataType.DATE),
                DatasetField(name="total", expression="amount", datatype=DataType.FLOAT),
                DatasetField(name="avg_amount", expression="amount", datatype=DataType.FLOAT),
            ],
            relationships=[DatasetRelationship(to="refunds", from_columns=["id"], to_columns=["order_id"])],
        ),
        SlayerDataset(
            name="customers", source="customers", primary_key=["id"], data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="region", expression="region", datatype=DataType.STRING),
            ],
        ),
        SlayerDataset(
            name="refunds", source="refunds", primary_key=["id"], data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="order_id", expression="order_id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ],
        ),
        SlayerDataset(
            name="pct_amounts", source="pct_amounts", primary_key=["id"], data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ],
        ),
        streak_dataset(_DS),
    ]


@pytest.fixture(scope="module")
def _spark_base(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[YAMLStorage, str]]:
    with _seeded_database(spark_server, _BASE_SEED) as database:
        storage = _storage(
            str(tmp_path_factory.mktemp("spark_env")), _datasource(*spark_server, schema_name=database),
            _base_datasets(),
        )
        yield storage, database


@pytest.fixture
def spark_env(_spark_base: tuple[YAMLStorage, str]) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_spark_base[0])


async def _count_by(engine: SlayerQueryEngine, *, dimension: str, **query: Any) -> dict[Any, int]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        "dimensions": [f"orders.{dimension}"], **query,
    }))
    return {r[f"orders.{dimension}"]: int(r["n"]) for r in resp.data}


async def _buckets(engine: SlayerQueryEngine, *, field: str, granularity: str, width: int = 10) -> dict[str, int]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        "time_dimensions": [{"field": f"orders.{field}", "granularity": granularity}],
    }))
    return {str(r[f"orders.{field}"])[:width]: int(r["n"]) for r in resp.data}


async def _count(engine: SlayerQueryEngine, *filters: str) -> int:
    result = await engine.execute(query=SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "filters": list(filters),
    }))
    return int(result.data[0]["orders._count"])


class TestSparkQueries:
    async def test_try_cast_integer_targets(self, spark_env: SlayerQueryEngine) -> None:
        await check_try_cast_targets(spark_env, dataset="orders")

    async def test_author_casts(self, spark_env: SlayerQueryEngine) -> None:
        await check_author_casts(spark_env, dataset="orders")
        await check_boolean_casts(spark_env, dataset="orders")

    async def test_count_all(self, spark_env: SlayerQueryEngine) -> None:
        assert await _count(spark_env) == 6

    async def test_the_space_class_matches_form_feed_and_vertical_tab(self, spark_env: SlayerQueryEngine) -> None:
        """``\\s`` matches a form feed and a vertical tab, never the letters ``f`` and ``v``."""
        subjects = {"ff": "paid\x0clate", "vt": "paid\x0blate", "f": "paidflate", "v": "paidvlate", "sp": "paid late"}
        resp = await spark_env.execute(SlayerQuery.model_validate({
            "population": "orders", "filters": ["orders.id = 1"],
            "dimensions": [{"field": f"regexp_like('{s}', 'paid\\slate')", "alias": k} for k, s in subjects.items()]}))
        (row,) = resp.data
        assert {k: bool(row[k]) for k in subjects} == {"ff": True, "vt": True, "f": False, "v": False, "sp": True}, \
            resp.sql

    async def test_regex_literal_extension_column(self, spark_env: SlayerQueryEngine) -> None:
        """A ``(?:...)`` regex literal and a ``%`` LIKE pattern execute verbatim."""
        orders = await spark_env.storage.get_dataset("orders")
        assert orders is not None
        await spark_env.storage.save_dataset(orders.model_copy(update={"name": "orders_rx", "fields": [
            *orders.fields, DatasetField(name="rx", expression=_native(
                "CASE WHEN status LIKE '%pend%' OR status = '(?i)(?:too complicated|too complex)' THEN 1 ELSE 0 END",
            ), datatype=DataType.FLOAT),
        ]}))
        result = await spark_env.execute(query=SlayerQuery(
            population="orders_rx",
            dimensions=[QueryDimension(field="orders_rx.rx")],
            metrics=[QueryMetric(metric="count(orders_rx.*)")],
        ))
        assert {int(r["orders_rx.rx"]): r["orders_rx._count"] for r in result.data} == {1: 2, 0: 4}

    async def test_sum_measure(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "sum(orders.total)"}],
        }))
        assert float(result.data[0]["orders.total_sum"]) == pytest.approx(875.0)

    async def test_string_hygiene_functions_execute(self, spark_env: SlayerQueryEngine) -> None:
        for filt in ("lower(orders.status) = 'completed'", "substr(orders.status, 1, 4) = 'comp'"):
            assert await _count(spark_env, filt) == 3, filt

    async def test_trunc_truncates_toward_zero(self, spark_env: SlayerQueryEngine) -> None:
        for filt, expected in (("trunc(orders.total) >= 100", 4), ("trunc(orders.total / 40.0) == 2", 1)):
            assert await _count(spark_env, filt) == expected, filt

    async def test_avg_measure(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "avg(orders.avg_amount)"}],
        }))
        assert float(result.data[0]["orders.avg_amount_avg"]) == pytest.approx(875.0 / 6)

    async def test_group_by_status(self, spark_env: SlayerQueryEngine) -> None:
        assert await _count_by(spark_env, dimension="status") == {"completed": 3, "pending": 2, "cancelled": 1}

    async def test_filter_equals(self, spark_env: SlayerQueryEngine) -> None:
        assert await _count(spark_env, "orders.status == 'completed'") == 3

    async def test_filter_gt(self, spark_env: SlayerQueryEngine) -> None:
        assert await _count(spark_env, "orders.total > 100") == 3

    async def test_composite_filter(self, spark_env: SlayerQueryEngine) -> None:
        assert await _count(spark_env, "orders.status == 'completed' or orders.status == 'pending'") == 5

    async def test_order_by_desc(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "count(orders.*)", "direction": "desc"}],
        }))
        assert result.data[0]["orders.status"] == "completed"

    async def test_limit(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "limit": 2,
        }))
        assert result.row_count == 2

    async def test_limit_offset(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}], "dimensions": ["orders.status"],
            "order": [{"field": "orders.status", "direction": "asc"}], "limit": 2, "offset": 1,
        }))
        assert [r["orders.status"] for r in result.data] == ["completed", "pending"]

    async def test_multiple_measures(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}, {"metric": "sum(orders.total)"}],
            "dimensions": ["orders.status"],
        }))
        completed = next(r for r in result.data if r["orders.status"] == "completed")
        assert completed["orders._count"] == 3
        assert float(completed["orders.total_sum"]) == pytest.approx(450.0)

    async def test_division_by_zero_is_null(self, spark_env: SlayerQueryEngine) -> None:
        """Spec: queries/scalar-functions › Division by zero under both settings."""
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "sum(orders.total) / count(refunds.id)", "alias": "per_refund"}],
        }))
        got = {r["orders.status"]: r["per_refund"] for r in result.data}
        assert got["pending"] is None, result.sql
        assert got["cancelled"] is None, result.sql
        assert float(got["completed"]) == pytest.approx(225.0), result.sql

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_month_granularity(self, spark_env: SlayerQueryEngine, column: str) -> None:
        assert await _buckets(spark_env, field=column, granularity="month") == {
            "2024-01-01": 2, "2024-02-01": 2, "2024-03-01": 2,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_granularity(self, spark_env: SlayerQueryEngine, column: str) -> None:
        assert await _buckets(spark_env, field=column, granularity="week") == {
            "2024-01-15": 2, "2024-02-05": 1, "2024-02-12": 1, "2024-02-26": 1, "2024-03-04": 1,
        }

    @pytest.mark.parametrize("column", ["created_at", "created_on"])
    async def test_week_sunday_granularity(self, spark_env: SlayerQueryEngine, column: str) -> None:
        assert await _buckets(spark_env, field=column, granularity="week_sunday") == {
            "2024-01-14": 2, "2024-02-04": 1, "2024-02-11": 1, "2024-02-25": 1, "2024-03-10": 1,
        }

    async def test_day_and_hour_buckets_are_their_start(self, spark_env: SlayerQueryEngine) -> None:
        """Spec: queries/date-functions › Day and hour buckets."""
        days = await _buckets(spark_env, field="created_at", granularity="day")
        assert days == {ts[:10]: 1 for *_, ts in _BASE_ORDERS}
        hours = await _buckets(spark_env, field="created_at", granularity="hour", width=19)
        assert hours == {ts: 1 for *_, ts in _BASE_ORDERS}

    async def test_time_dimension_with_date_range(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_at", "granularity": "month",
                "date_range": ["2024-01-01", "2024-02-28"],
            }],
        }))
        assert sum(r["orders._count"] for r in result.data) == 4

    async def test_date_range_on_date_column(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
            "time_dimensions": [{
                "field": "orders.created_on", "granularity": "day",
                "date_range": ["2024-02-10", "2024-03-01"],
            }],
        }))
        assert sum(r["orders._count"] for r in result.data) == 3

    async def _march(self, engine: SlayerQueryEngine, *metrics: QueryMetric, month: str = "03",
                     last_day: int = 31) -> dict[str, Any]:
        result = await engine.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(
                field="orders.created_at", granularity=TimeGranularity.MONTH,
                date_range=[f"2024-{month}-01", f"2024-{month}-{last_day}"],
            )],
            metrics=[QueryMetric(metric="sum(orders.total)"), *metrics],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 1
        return result.data[0]

    async def test_time_shift_with_date_range(self, spark_env: SlayerQueryEngine) -> None:
        row = await self._march(
            spark_env, QueryMetric(metric="time_shift(sum(orders.total), -1, 'month')", alias="prev_month"))
        assert float(row["orders.total_sum"]) == pytest.approx(375.0)
        assert float(row["prev_month"]) == pytest.approx(200.0)

    async def test_change_with_date_range(self, spark_env: SlayerQueryEngine) -> None:
        row = await self._march(spark_env, QueryMetric(metric="change(sum(orders.total))", alias="amount_change"))
        assert float(row["amount_change"]) == pytest.approx(175.0)

    async def test_change_pct_with_date_range(self, spark_env: SlayerQueryEngine) -> None:
        row = await self._march(spark_env, QueryMetric(metric="change_pct(sum(orders.total))", alias="pct"))
        assert float(row["pct"]) == pytest.approx(0.875)

    async def test_multiple_date_range_shifts(self, spark_env: SlayerQueryEngine) -> None:
        row = await self._march(
            spark_env,
            QueryMetric(metric="time_shift(sum(orders.total), -1, 'month')", alias="prev"),
            QueryMetric(metric="time_shift(sum(orders.total), 1, 'month')", alias="next"),
            month="02", last_day=29,
        )
        assert float(row["orders.total_sum"]) == pytest.approx(200.0)
        assert float(row["prev"]) == pytest.approx(300.0)
        assert float(row["next"]) == pytest.approx(375.0)

    async def test_consecutive_periods_with_boolean_predicate(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery(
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
        self, spark_env: SlayerQueryEngine, column: str, granularity: str,
    ) -> None:
        await assert_calendar_streak(spark_env, field=column, granularity=granularity)


class TestSparkInvariants:
    async def test_sum_of_grouped_counts_equals_total(self, spark_env: SlayerQueryEngine) -> None:
        grouped = await _count_by(spark_env, dimension="status")
        assert sum(grouped.values()) == await _count(spark_env) == 6

    async def test_adding_a_measure_keeps_rows(self, spark_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"],
                "metrics": [{"metric": f} for f in measures],
            })

        narrow = await spark_env.execute(query=query("count(orders.*)"))
        wide = await spark_env.execute(query=query("count(orders.*)", "sum(orders.total)", "median(orders.total)"))
        assert wide.row_count == narrow.row_count == 3
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {
            r["orders.status"]: r["orders._count"] for r in narrow.data
        }


# ---------------------------------------------------------------------------
# Median / percentile (spec: aggregations/distinct-and-percentiles › Percentiles are exact on Spark and Databricks)
# ---------------------------------------------------------------------------


class TestSparkMedianPercentile:
    async def test_median_and_percentiles_are_exact(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders",
            "metrics": [
                {"metric": "median(orders.total)", "alias": "p50"},
                {"metric": "percentile(orders.total, p=0.9)", "alias": "p90"},
                {"metric": "percentile(orders.total, p=0.25)", "alias": "p25"},
            ],
        }))
        row = result.data[0]
        assert (float(row["p50"]), float(row["p90"]), float(row["p25"])) == pytest.approx((125.0, 250.0, 81.25))

    async def test_grouped_median_is_exact(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "median(orders.total)", "alias": "p50"}],
        }))
        by_status = {r["orders.status"]: float(r["p50"]) for r in result.data}
        assert by_status == pytest.approx({"completed": 150, "pending": 175, "cancelled": 75})

    async def test_p90_is_interpolated(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "pct_amounts",
            "metrics": [{"metric": "percentile(pct_amounts.amount, p=0.9)", "alias": "p90"}],
        }))
        assert float(result.data[0]["p90"]) == pytest.approx(240.0)

    async def test_emits_no_approximate_percentile(self, spark_env: SlayerQueryEngine) -> None:
        """Spec: aggregations/distinct-and-percentiles › Exact median."""
        dry = await spark_env.execute(
            query=SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "median(orders.total)"}, {"metric": "percentile(orders.total, p=0.25)"}],
            }), dry_run=True,
        )
        assert dry.sql is not None
        assert "APPROX" not in dry.sql.upper(), dry.sql


@pytest.fixture(scope="module")
def _spark_dev2458(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, dev2458.statements(dialect="spark")) as database:
        ds = _datasource(*spark_server, schema_name=database)
        yield _storage(str(tmp_path_factory.mktemp("spark_dev2458")), ds, dev2458.datasets(data_source=_DS))


class TestSparkDistinctAndPercentiles:
    """Spec: aggregations/distinct-and-percentiles › The matrix on Spark; A discrete percentile of a date and of text."""

    @pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_types], ids=lambda c: c.__name__)
    async def test_matrix(self, _spark_dev2458: YAMLStorage, check: Any) -> None:
        await dev2458.run_check(check, storage=_spark_dev2458)


# ---------------------------------------------------------------------------
# Native statistics, approximate distinct, first / last
# ---------------------------------------------------------------------------


class TestSparkStatAggregations:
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
    async def test_native_statistic(self, spark_env: SlayerQueryEngine, formula: str, expected: float) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": formula, "alias": "v"}],
        }))
        assert float(result.data[0]["v"]) == pytest.approx(expected, rel=1e-6)

    async def test_approx_distinct(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "metrics": [{"metric": "count_distinct_approx(orders.customer_id)", "alias": "v"}],
        }))
        assert int(result.data[0]["v"]) == 3
        assert "APPROX_COUNT_DISTINCT(" in (result.sql or "").upper()

    async def test_first_and_last(self, spark_env: SlayerQueryEngine) -> None:
        result = await spark_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["orders.status"],
            "metrics": [{"metric": "first(orders.total, orders.created_at)", "alias": "f"},
                        {"metric": "last(orders.total, orders.created_at)", "alias": "l"}],
        }))
        got = {r["orders.status"]: (float(r["f"]), float(r["l"])) for r in result.data}
        assert got == {"completed": (100.0, 150.0), "pending": (50.0, 300.0), "cancelled": (75.0, 75.0)}, result.sql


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
def spark_cross_dataset_env(spark_server: Server, tmp_path: Path) -> Iterator[SlayerQueryEngine]:
    seed = [
        "CREATE TABLE customers (id INT, name STRING, region STRING, score DOUBLE) USING parquet",
        _ORDERS_DDL,
        "INSERT INTO customers VALUES (1, 'Alice', 'US', 90.0), (2, 'Bob', 'EU', 60.0), (3, 'Charlie', 'US', 80.0)",
        f"INSERT INTO orders VALUES {_orders_rows(_CROSS_ORDERS)}",
    ]
    with _seeded_database(spark_server, seed) as database:
        storage = _storage(str(tmp_path), _datasource(*spark_server, schema_name=database), [
            SlayerDataset(
                name="orders", source="orders", primary_key=["id"], data_source=_DS, default_time_dimension="created_at",
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="status", expression="status", datatype=DataType.STRING),
                    DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
                    DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
                    DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                    DatasetField(name="total", expression="amount", datatype=DataType.FLOAT),
                ],
                relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
            ),
            SlayerDataset(
                name="customers", source="customers", primary_key=["id"], data_source=_DS,
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="name", expression="name", datatype=DataType.STRING),
                    DatasetField(name="region", expression="region", datatype=DataType.STRING),
                    DatasetField(name="avg_score", expression="score", datatype=DataType.FLOAT),
                ],
            ),
        ])
        yield SlayerQueryEngine(storage=storage)


def _monthly(**fields: Any) -> SlayerQuery:
    return SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
        metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.total)")], **fields,
    )


class TestCrossModelAndMultistageSpark:
    async def test_cross_model_measure(self, spark_cross_dataset_env: SlayerQueryEngine) -> None:
        result = await spark_cross_dataset_env.execute(query=SlayerQuery(
            population="orders",
            time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
            metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="avg(customers.avg_score)")],
            order=[OrderItem(field="orders.created_at", direction="asc")],
        ))
        assert result.row_count == 3
        assert [float(r["customers.avg_score_avg"]) for r in result.data] == pytest.approx([90.0, 60.0, 85.0])

    async def test_query_list_named(self, spark_cross_dataset_env: SlayerQueryEngine) -> None:
        outer = SlayerQuery(population="monthly", metrics=[QueryMetric(metric="count(monthly.*)")])
        result = await spark_cross_dataset_env.execute(query=[_monthly(name="monthly"), outer])
        assert result.data[0]["monthly._count"] == 3

    async def test_create_model_from_query(self, spark_cross_dataset_env: SlayerQueryEngine) -> None:
        saved = await spark_cross_dataset_env.create_dataset_from_query(query=_monthly(), name="spark_monthly")
        assert saved.source_queries is not None
        result = await spark_cross_dataset_env.execute(
            query=SlayerQuery(population="spark_monthly", metrics=[QueryMetric(metric="count(spark_monthly.*)")])
        )
        assert result.data[0]["spark_monthly._count"] == 3

    async def test_sql_dimension(self, spark_cross_dataset_env: SlayerQueryEngine) -> None:
        result = await spark_cross_dataset_env.execute(query=SlayerQuery(
            population="orders",
            dimensions=[QueryDimension(field="CASE WHEN orders.amount > 100 THEN 'high' ELSE 'low' END", alias="tier")],
            metrics=[QueryMetric(metric="count(orders.*)")],
        ))
        assert {r["tier"]: r["orders._count"] for r in result.data} == {"high": 3, "low": 3}

    async def test_grouped_counts_across_join_sum_to_total(self, spark_cross_dataset_env: SlayerQueryEngine) -> None:
        result = await spark_cross_dataset_env.execute(query=SlayerQuery.model_validate({
            "population": "orders", "dimensions": ["customers.region"],
            "metrics": [{"metric": "count(orders.*)", "alias": "n"}],
        }))
        assert {r["customers.region"]: int(r["n"]) for r in result.data} == {"US": 4, "EU": 2}

    async def test_joined_measure_keeps_rows(self, spark_cross_dataset_env: SlayerQueryEngine) -> None:
        def query(*measures: str) -> SlayerQuery:
            return SlayerQuery.model_validate({
                "population": "orders", "dimensions": ["orders.status"],
                "metrics": [{"metric": f} for f in measures],
            })

        narrow = await spark_cross_dataset_env.execute(query=query("count(*)"))
        wide = await spark_cross_dataset_env.execute(query=query("count(*)", "avg(customers.avg_score)"))
        assert wide.row_count == narrow.row_count == 2
        assert {r["orders.status"]: r["orders._count"] for r in wide.data} == {"completed": 4, "pending": 2}


@pytest.fixture
def spark_derived_chain_env(spark_server: Server, tmp_path: Path) -> Iterator[SlayerQueryEngine]:
    seed = [
        "CREATE TABLE b_tbl (id INT, foo_raw DOUBLE) USING parquet",
        "CREATE TABLE a_tbl (id INT, bar DOUBLE, b_id INT, raw_a DOUBLE) USING parquet",
        "INSERT INTO b_tbl VALUES (1, 200.0), (2, 50.0)",
        "INSERT INTO a_tbl VALUES (10, 4.0, 1, 100.0), (11, 1.0, 2, 5.0)",
    ]
    with _seeded_database(spark_server, seed) as database:
        storage = _storage(str(tmp_path), _datasource(*spark_server, schema_name=database), [
            SlayerDataset(
                name="b_tbl", data_source=_DS, source="b_tbl", primary_key=["id"],
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="foo_raw", expression="foo_raw", datatype=DataType.FLOAT),
                    DatasetField(name="foo_normalized", expression=_native("foo_raw / 100.0"), datatype=DataType.FLOAT),
                ],
            ),
            SlayerDataset(
                name="a_tbl", data_source=_DS, source="a_tbl", primary_key=["id"],
                fields=[
                    DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                    DatasetField(name="bar", expression="bar", datatype=DataType.FLOAT),
                    DatasetField(name="b_id", expression="b_id", datatype=DataType.INTEGER),
                    DatasetField(name="raw_a", expression="raw_a", datatype=DataType.FLOAT),
                    DatasetField(name="ratio_using_derived", expression=_native("a_tbl.bar / b_tbl.foo_normalized"),
                                 datatype=DataType.FLOAT),
                ],
                relationships=[DatasetRelationship(to="b_tbl", from_columns=["b_id"], to_columns=["id"])],
            ),
        ])
        yield SlayerQueryEngine(storage=storage)


async def test_cross_model_derived_columnsql(spark_derived_chain_env: SlayerQueryEngine) -> None:
    response = await spark_derived_chain_env.execute(SlayerQuery(
        population="a_tbl",
        dimensions=[QueryDimension(field="a_tbl.id"), QueryDimension(field="a_tbl.ratio_using_derived")],
        order=[OrderItem(field="a_tbl.id", direction="asc")],
    ))
    assert [float(r["a_tbl.ratio_using_derived"]) for r in response.data] == [pytest.approx(2.0)] * 2


# ---------------------------------------------------------------------------
# epoch and the ISO calendar parts (spec: queries/date-functions › ISO parts and the epoch)
# ---------------------------------------------------------------------------


@pytest.fixture
def spark_epoch_env(spark_server: Server, tmp_path: Path) -> Iterator[SlayerQueryEngine]:
    seed = ["CREATE TABLE ep (id INT, ts TIMESTAMP_NTZ, d DATE) USING parquet",
            "INSERT INTO ep VALUES (1, TIMESTAMP_NTZ '1970-01-01 00:00:00.999999', DATE '1970-01-02'), "
            "(2, TIMESTAMP_NTZ '2024-01-01 00:00:01.500000', DATE '1969-12-31'), "
            "(3, TIMESTAMP_NTZ '2024-01-02 03:04:05.123456', DATE '2021-01-03')"]
    with _seeded_database(spark_server, seed) as database:
        storage = _storage(str(tmp_path), _datasource(*spark_server, schema_name=database), [SlayerDataset(
            name="ep", source="ep", primary_key=["id"], data_source=_DS, fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="ts", expression="ts", datatype=DataType.DATETIME),
                DatasetField(name="d", expression="d", datatype=DataType.DATE)],
        )])
        yield SlayerQueryEngine(storage=storage)


async def _ep(engine: SlayerQueryEngine, **dimensions: str) -> dict[int, dict[str, Any]]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "ep", "distinct_dimension_values": False,
        "dimensions": ["ep.id", *({"field": expr, "alias": alias} for alias, expr in dimensions.items())],
    }))
    return {int(r["ep.id"]): {alias: r[alias] for alias in dimensions} for r in resp.data}


async def test_epoch_keeps_microseconds(spark_epoch_env: SlayerQueryEngine) -> None:
    got = await _ep(spark_epoch_env, t="date_part('epoch', ep.ts)", d="date_part('epoch', ep.d)")
    assert {i: (float(v["t"]), float(v["d"])) for i, v in got.items() if i < 3} == {
        1: (0.999999, 86400.0), 2: (1704067201.5, -86400.0)}
    assert float(got[3]["t"]) == pytest.approx(1704164645.123456, abs=1e-6)


async def test_iso_parts_of_a_year_end_sunday(spark_epoch_env: SlayerQueryEngine) -> None:
    got = await _ep(spark_epoch_env, y="date_part('isoyear', ep.d)", dow="date_part('isodow', ep.d)",
                    w="date_part('week', ep.d)")
    assert {k: int(v) for k, v in got[3].items()} == {"y": 2020, "dow": 7, "w": 53}


# ---------------------------------------------------------------------------
# log10 / log2, windowed-field filter
# ---------------------------------------------------------------------------


@pytest.fixture
def spark_log_env(spark_server: Server, tmp_path: Path) -> Iterator[SlayerQueryEngine]:
    seed = ["CREATE TABLE orders (id INT, amount DOUBLE) USING parquet",
            "INSERT INTO orders VALUES (1, 100.0), (2, 256.0), (3, 300.0)"]
    with _seeded_database(spark_server, seed) as database:
        storage = _storage(str(tmp_path), _datasource(*spark_server, schema_name=database), [SlayerDataset(
            name="orders", source="orders", primary_key=["id"], data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
                DatasetField(name="log_amount", expression=_native("log10(amount)"), datatype=DataType.FLOAT),
                DatasetField(name="log2_amount", expression=_native("log2(amount)"), datatype=DataType.FLOAT),
            ],
        )])
        yield SlayerQueryEngine(storage=storage)


async def test_log10_log2_round_trip(spark_log_env: SlayerQueryEngine) -> None:
    result = await spark_log_env.execute(SlayerQuery.model_validate({
        "population": "orders",
        "metrics": [{"metric": "max(orders.log_amount)", "alias": "l10"},
                    {"metric": "max(orders.log2_amount)", "alias": "l2"}],
    }))
    assert float(result.data[0]["l10"]) == pytest.approx(math.log10(300.0), rel=1e-9)
    assert float(result.data[0]["l2"]) == pytest.approx(math.log2(300.0), rel=1e-9)
    sql = (result.sql or "").lower().replace(" ", "")
    assert "log10(" in sql, result.sql
    assert "log2(" in sql, result.sql
    assert "log(10," not in sql, result.sql
    assert "log(2," not in sql, result.sql


@pytest.fixture
def spark_planets_env(spark_server: Server, tmp_path: Path) -> Iterator[SlayerQueryEngine]:
    seed = [
        "CREATE TABLE planets (id INT, name STRING, mass DOUBLE) USING parquet",
        "INSERT INTO planets VALUES (1, 'Mercury', 0.33), (2, 'Venus', 4.87), (3, 'Earth', 5.97), "
        "(4, 'Mars', 0.642), (5, 'Jupiter', 1898.0), (6, 'Saturn', 568.0)",
    ]
    with _seeded_database(spark_server, seed) as database:
        storage = _storage(str(tmp_path), _datasource(*spark_server, schema_name=database), [SlayerDataset(
            name="planets", source="planets", primary_key=["id"], data_source=_DS,
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="name", expression="name", datatype=DataType.STRING),
                DatasetField(name="mass", expression="mass", datatype=DataType.FLOAT),
                DatasetField(name="rn", expression=_native("row_number() over (order by mass desc)"),
                             datatype=DataType.FLOAT),
            ],
        )])
        yield SlayerQueryEngine(storage=storage)


async def test_filter_on_windowed_column(spark_planets_env: SlayerQueryEngine) -> None:
    """A filter on a windowed field applies outside the materialised window."""
    result = await spark_planets_env.execute(SlayerQuery.model_validate(
        {"population": "planets", "dimensions": ["planets.name"], "filters": ["planets.rn <= 3"]}))
    assert {r["planets.name"] for r in result.data} == {"Jupiter", "Saturn", "Earth"}


# ---------------------------------------------------------------------------
# String literals: one escape for both server lines (spec: queries/scalar-functions › A quote in a string literal)
# ---------------------------------------------------------------------------

_ESC_ROWS = [(1, "a\\'b", 10.0), (2, "plain", 20.0), (3, 'say "hi"', 30.0), (4, "back\\slash", 40.0),
             (5, "O'Brien", 50.0), (6, "OBrien", 60.0)]


@pytest.fixture(scope="module")
def _spark_esc_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    seed = [
        "CREATE TABLE esc (id INT, status STRING, amount DOUBLE) USING parquet",
        "INSERT INTO esc VALUES " + ", ".join(f"({i}, {_literal(s)}, {a})" for i, s, a in _ESC_ROWS),
    ]
    fields = [
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
        DatasetField(name="status", expression="status", datatype=DataType.STRING),
        DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
    ]
    with _seeded_database(spark_server, seed) as database:
        yield _storage(str(tmp_path_factory.mktemp("spark_esc")), _datasource(*spark_server, schema_name=database), [
            SlayerDataset(name="esc", source="esc", primary_key=["id"], data_source=_DS, filters=["status = '{v}'"], fields=fields),
            SlayerDataset(name="esc_all", source="esc", primary_key=["id"], data_source=_DS, fields=fields),
        ])


class TestSparkStringLiterals:
    @pytest.mark.parametrize("value,expected", [
        ("a\\'b", 10.0), ('say "hi"', 30.0), ("back\\slash", 40.0), ("O'Brien", 50.0),
    ])
    async def test_variable_matches_only_its_row(self, _spark_esc_storage: YAMLStorage, value: str,
                                                 expected: float) -> None:
        resp = await SlayerQueryEngine(storage=_spark_esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "sum(esc.amount)"}], "variables": {"v": value},
        }))
        assert resp.row_count == 1
        assert float(resp.data[0]["esc.amount_sum"]) == expected, resp.sql

    async def test_breakout_attempt_matches_nothing(self, _spark_esc_storage: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_spark_esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc", "metrics": [{"metric": "count(esc.*)"}], "variables": {"v": "x' OR '1'='1"},
        }))
        assert int(resp.data[0]["esc._count"]) == 0

    async def test_a_doubled_quote_in_a_filter_literal(self, _spark_esc_storage: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_spark_esc_storage).execute(SlayerQuery.model_validate({
            "population": "esc_all", "dimensions": ["esc_all.id"], "filters": ["esc_all.status = 'O''Brien'"],
        }))
        assert [int(r["esc_all.id"]) for r in resp.data] == [5], resp.sql


# No dotted-schema or JSON-cell group: Spark refuses a database name holding a dot, and returns no JSON-typed column.

# ---------------------------------------------------------------------------
# Ingestion (spec: queries/time-zones › A Spark TIMESTAMP column is an instant; models/list-columns)
# ---------------------------------------------------------------------------

_INGEST_SEED = [
    "CREATE TABLE customers (id INT, name STRING) USING parquet",
    "CREATE TABLE orders (id INT, customer_id BIGINT, quantity INT, amount DOUBLE COMMENT 'Order amount', "
    "price DECIMAL(10, 2), status STRING, created_at TIMESTAMP_NTZ, created_tz TIMESTAMP, "
    "created_ltz TIMESTAMP_LTZ, order_date DATE, is_paid BOOLEAN) USING parquet COMMENT 'All orders'",
    "INSERT INTO customers VALUES (1, 'Acme')",
    "INSERT INTO orders VALUES (1, 1, 5, 100.0, 9.99, 'completed', TIMESTAMP_NTZ '2024-01-01 10:00:00', "
    "TIMESTAMP '2024-01-01 10:00:00 UTC', TIMESTAMP '2024-01-01 10:00:00 UTC', DATE '2024-01-01', TRUE)",
]


@pytest.fixture(scope="module")
def spark_ingest_ds(spark_server: Server) -> Iterator[DatasourceConfig]:
    with _seeded_database(spark_server, _INGEST_SEED) as database:
        yield _datasource(*spark_server, schema_name=database)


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


class TestSparkIngestion:
    def test_column_types(self, spark_ingest_ds: DatasourceConfig) -> None:
        """Spec: queries/time-zones › Ingested types."""
        columns = {c.name: c for c in _ingested(spark_ingest_ds, "orders").fields}
        assert {name: c.datatype for name, c in columns.items()} == {
            "id": DataType.INTEGER, "customer_id": DataType.INTEGER, "quantity": DataType.INTEGER,
            "amount": DataType.FLOAT, "price": DataType.DECIMAL, "status": DataType.STRING,
            "created_at": DataType.DATETIME, "created_tz": DataType.DATETIME_TZ,
            "created_ltz": DataType.DATETIME_TZ, "order_date": DataType.DATE, "is_paid": DataType.BOOLEAN,
        }
        assert "DECIMAL" in (columns["price"].db_type or "").upper()

    def test_comments_imported(self, spark_ingest_ds: DatasourceConfig) -> None:
        orders = _ingested(spark_ingest_ds, "orders")
        assert orders.description == "All orders"
        by_name = {c.name: c for c in orders.fields}
        assert by_name["amount"].description == "Order amount"
        assert by_name["status"].description is None
        assert _ingested(spark_ingest_ds, "customers").description is None

    def test_no_keys_or_joins_discovered(self, spark_ingest_ds: DatasourceConfig) -> None:
        orders = _ingested(spark_ingest_ds, "orders")
        assert orders.primary_key == []
        assert orders.relationships == []

    async def test_reingest_is_idempotent_and_shows_no_drift(self, spark_ingest_ds: DatasourceConfig,
                                                             tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(spark_ingest_ds)
        engine = SlayerQueryEngine(storage=storage)
        client = engine.client_for(spark_ingest_ds)
        try:
            await ingest_datasource_idempotent(datasource=spark_ingest_ds, storage=storage, client=client)
            first = await _stored_dumps(storage, "orders", "customers")
            await ingest_datasource_idempotent(datasource=spark_ingest_ds, storage=storage, client=client)
            assert await _stored_dumps(storage, "orders", "customers") == first
            assert await engine.validate_datasets(data_source=spark_ingest_ds.name) == []
        finally:
            await engine.aclose()
            engine.close()

    async def test_the_type_probe_reads_an_instant(self, spark_ingest_ds: DatasourceConfig) -> None:
        client = SlayerSQLClient(datasource=spark_ingest_ds)
        try:
            types = await client.get_result_column_types(render_type_probe(
                exp.select("created_at", "created_tz", "created_ltz").from_("orders"),
                dialect=dialect_for_ds_type("spark")))
        finally:
            await client.aclose()
            client.close()
        assert {name: t.type for name, t in types.items()} == {
            "created_at": DataType.DATETIME, "created_tz": DataType.DATETIME_TZ, "created_ltz": DataType.DATETIME_TZ}


# ---------------------------------------------------------------------------
# Decimal native-type preservation
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_decimal_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    seed = [
        "CREATE TABLE decimal_orders (id INT, amount DECIMAL(18, 2), short_amount DECIMAL(16, 4)) USING parquet",
        "INSERT INTO decimal_orders VALUES (1, 90071992547409.91, 900719925474.0992), (2, 0.02, 0.0001)",
    ]
    with _seeded_database(spark_server, seed) as database:
        datasource = _datasource(*spark_server, schema_name=database)
        yield _storage(
            str(tmp_path_factory.mktemp("spark_decimal")), datasource, [_ingested(datasource, "decimal_orders")],
        )


@pytest.mark.parametrize("measure,key,expected", [
    ("sum(decimal_orders.amount)", "decimal_orders.amount_sum", Decimal("90071992547409.93")),
    ("sum(decimal_orders.short_amount)", "decimal_orders.short_amount_sum", Decimal("900719925474.0993")),
])
async def test_decimal_sum_preserves_exact_value(_spark_decimal_storage: YAMLStorage, measure: str, key: str,
                                                 expected: Decimal) -> None:
    engine = SlayerQueryEngine(storage=_spark_decimal_storage)
    result = await engine.execute(query=SlayerQuery.model_validate(
        {"population": "decimal_orders", "metrics": [{"metric": measure}]}))
    assert " AS DOUBLE" not in (result.sql or "").upper(), result.sql
    assert isinstance(result.data[0][key], Decimal)
    assert result.data[0][key] == expected


# ---------------------------------------------------------------------------
# Statement timeout (spec: database/execution › Spark enforces the statement timeout)
# ---------------------------------------------------------------------------

#: Sleeps 20 seconds on the server, so a missing timeout fails rather than hangs.
_SLOW_SQL = "SELECT java_method('java.lang.Thread', 'sleep', 20000L) AS z"
_ONE = exp.select(exp.Literal.number(1).as_("x"))


def _timeouts_sent(statements: Iterable[str]) -> list[str]:
    return [s.partition("=")[2].strip() for s in statements if s.upper().startswith("SET") and _TIMEOUT_SETTING in s]


@pytest.fixture
def spark_client(spark_server: Server) -> Iterator[SlayerSQLClient]:
    client = SlayerSQLClient(datasource=_datasource(*spark_server, schema_name="default"))
    yield client
    client.close()


@pytest.mark.timeout(240)
class TestSparkStatementTimeout:
    """Spec: database/execution › An over-time statement is cancelled."""

    async def test_timeout_stops_long_query(self, spark_client: SlayerSQLClient) -> None:
        started = clock.monotonic()
        try:
            with pytest.raises(StatementTimedOut):
                await spark_client.execute(sql=_SLOW_SQL, timeout_seconds=1)
            assert clock.monotonic() - started < 15
            assert (await spark_client.execute(sql="SELECT 1 AS x")).rows == [{"x": 1}]
        finally:
            await spark_client.aclose()

    def test_timeout_stops_long_query_sync(self, spark_client: SlayerSQLClient) -> None:
        started = clock.monotonic()
        with pytest.raises(StatementTimedOut):
            spark_client.execute_sync(_SLOW_SQL, timeout_seconds=1)
        assert clock.monotonic() - started < 15
        assert spark_client.execute_sync("SELECT 1 AS x").rows == [{"x": 1}]

    def test_a_warm_connection_sets_the_timeout_once_and_again_when_it_changes(
        self, spark_client: SlayerSQLClient, spark_container: DockerContainer,
    ) -> None:
        """Spec: database/execution › A warm connection sets the timeout once; A changed timeout is re-set."""
        before = len(_submitted(spark_container))
        for marker in ("tm1", "tm2", "tm3"):
            spark_client.execute_sync(f"SELECT '{marker}' AS m", timeout_seconds=30)
        spark_client.execute_sync("SELECT 'tm4' AS m", timeout_seconds=5)
        sent = _submitted(spark_container)[before:]
        assert _timeouts_sent(sent) == ["30", "5"], sent
        assert len(sent) == 6, sent
        at = {name: next(i for i, s in enumerate(sent) if name in s) for name in ("tm1", "tm3", "tm4")}
        sets = [i for i, s in enumerate(sent) if s.upper().startswith("SET") and _TIMEOUT_SETTING in s]
        assert sets[0] < at["tm1"], sent
        assert at["tm3"] < sets[1] < at["tm4"], sent

    async def test_type_probe_is_timed(self, spark_client: SlayerSQLClient, spark_container: DockerContainer) -> None:
        """Spec: database/execution › The type probe is timed."""
        probe = render_type_probe(_ONE, dialect=dialect_for_ds_type("spark"))
        before = len(_submitted(spark_container))
        try:
            types = await spark_client.get_result_column_types(probe)
        finally:
            await spark_client.aclose()
        assert {name: t.type for name, t in types.items()} == {"x": DataType.INTEGER}
        assert _timeouts_sent(_submitted(spark_container)[before:]) == ["60"]

    def test_sync_type_probe_is_timed(self, spark_client: SlayerSQLClient, spark_container: DockerContainer) -> None:
        probe = render_type_probe(_ONE, dialect=dialect_for_ds_type("spark"))
        before = len(_submitted(spark_container))
        types = get_result_column_types_sync(
            probe, engine=spark_client._get_sync_engine_for_client(), db_type="spark", datasource_name=_DS,
        )
        assert {name: t.type for name, t in types.items()} == {"x": DataType.INTEGER}
        assert _timeouts_sent(_submitted(spark_container)[before:]) == ["60"]


# ---------------------------------------------------------------------------
# Reads only (spec: database/execution › Spark reads only)
# ---------------------------------------------------------------------------


def test_a_write_is_refused_by_the_client(spark_server: Server, spark_container: DockerContainer,
                                          _spark_base: tuple[YAMLStorage, str]) -> None:
    database = _spark_base[1]
    client = SlayerSQLClient(datasource=_datasource(*spark_server, schema_name=database))
    before = len(_submitted(spark_container))
    try:
        with pytest.raises(WriteStatementRefused):
            client.execute_sync("DROP TABLE pct_amounts")
    finally:
        client.close()
    assert not [s for s in _submitted(spark_container)[before:] if "DROP" in s.upper()]
    assert ("pct_amounts",) in [tuple(row[1:2]) for row in _run(spark_server, [f"SHOW TABLES IN {database}"])]


# ---------------------------------------------------------------------------
# Mode-B grammar and casts
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_dev2101_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, dev2101_statements()) as database:
        yield _storage(str(tmp_path_factory.mktemp("spark_dev2101")),
                       _datasource(*spark_server, schema_name=database), dev2101_datasets(data_source=_DS))


@pytest.fixture
def spark_grammar(_spark_dev2101_storage: YAMLStorage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_spark_dev2101_storage)


class TestSparkModeBGrammar:
    async def test_sql_forms(self, spark_grammar: SlayerQueryEngine) -> None:
        await check_server_forms(spark_grammar)

    async def test_null_ordering(self, spark_grammar: SlayerQueryEngine) -> None:
        await check_null_ordering(spark_grammar)

    async def test_try_cast(self, spark_grammar: SlayerQueryEngine) -> None:
        """Spec: queries/scalar-functions › TRY_CAST of an unconvertible value."""
        await check_try_cast(spark_grammar)

    async def test_try_cast_integer_targets(self, spark_grammar: SlayerQueryEngine) -> None:
        await check_try_cast_targets(spark_grammar, dataset="orders")

    async def test_author_casts(self, spark_grammar: SlayerQueryEngine) -> None:
        await check_author_casts(spark_grammar, dataset="orders")
        await check_boolean_casts(spark_grammar, dataset="orders")

    async def test_filtered_aggregations(self, spark_grammar: SlayerQueryEngine) -> None:
        await check_filtered_aggregations(spark_grammar)


# ---------------------------------------------------------------------------
# Mode-B date functions (the shared oracle matrix + spec scenarios)
# ---------------------------------------------------------------------------

_DATE_CASES = matrix_cases()
assert len(_DATE_CASES) == 118


@pytest.fixture(scope="module")
def _spark_dates_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    seed = server_seed_statements("spark", today=datetime.now(timezone.utc).date())
    with _seeded_database(spark_server, seed) as database:
        yield _storage(
            str(tmp_path_factory.mktemp("spark_dates")), _datasource(*spark_server, schema_name=database),
            all_datasets(data_source=_DS),
        )


@pytest.fixture
def spark_dates(_spark_dates_storage: YAMLStorage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_spark_dates_storage)


async def _order_value(engine: SlayerQueryEngine, expr: str, *, order_id: int) -> Any:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.id", {"field": expr, "alias": "v"}],
    }))
    return {int(r["orders.id"]): r["v"] for r in resp.data}[order_id]


class TestSparkDateFunctions:
    """Spec: queries/date-functions › The date matrix on Spark."""

    @pytest.mark.parametrize("case", _DATE_CASES, ids=[c.case_id for c in _DATE_CASES])
    async def test_matrix(self, spark_dates: SlayerQueryEngine, case: DateCase) -> None:
        assert_case((await spark_dates.execute(matrix_query(case))).data, case)

    async def test_scenarios(self, spark_dates: SlayerQueryEngine) -> None:
        await check_server_scenarios(spark_dates)

    @pytest.mark.parametrize("count,unit,expected", [
        (2, "hour", datetime(2024, 3, 1, 2, 0)),
        (-90, "minute", datetime(2024, 2, 29, 22, 30)),
        (30, "second", datetime(2024, 3, 1, 0, 0, 30)),
    ])
    async def test_sub_day_offset_of_a_date(
        self, spark_dates: SlayerQueryEngine, count: int, unit: str, expected: datetime,
    ) -> None:
        expr = f"date_add(orders.order_date, {count}, '{unit}')"
        assert_value(await _order_value(spark_dates, expr, order_id=1), expected, where=expr)

    async def test_iso_calendar_parts(self, spark_dates: SlayerQueryEngine) -> None:
        """Order 4 is 2024-12-30, a Monday in ISO week 1 of 2025."""
        assert await _order_value(spark_dates, "date_part('iso_year', orders.order_date)", order_id=4) == 2025
        assert await _order_value(spark_dates, "date_part('day_of_week', orders.order_date)", order_id=4) == 1

    async def test_hourly_time_dimension_keeps_the_hour(self, spark_dates: SlayerQueryEngine) -> None:
        resp = await spark_dates.execute(SlayerQuery.model_validate({
            "population": "dt", "dimensions": ["dt.id"],
            "time_dimensions": [{"field": "dt.t1", "granularity": "hour"}],
        }))
        buckets = {int(r["dt.id"]): r["dt.t1"] for r in resp.data}
        assert str(buckets[1])[:19] == "2024-01-31 23:00:00"
        assert str(buckets[4])[:19] == "2024-06-02 10:00:00"


# ---------------------------------------------------------------------------
# Time spine and custom granularities
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_spine_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, server_statements("spark")) as database:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("spark_spine")))
        base = _datasource(*spark_server, schema_name=database)
        for name, models in (("sp", server_datasets(data_source="sp")), ("sp_ts", server_datasets_ts(data_source="sp_ts"))):
            run_sync(storage.save_datasource(with_granularities(base, name=name)))
            for model in models:
                run_sync(storage.save_dataset(model))
        yield storage


class TestSparkTimeSpine:
    async def test_scenarios(self, _spark_spine_storage: YAMLStorage) -> None:
        await check_all(SlayerQueryEngine(storage=_spark_spine_storage), data_source="sp", ts_data_source="sp_ts")

    async def test_forty_days_without_a_recursive_cte(self, _spark_spine_storage: YAMLStorage) -> None:
        """Spec: queries/date-functions › The time spine on Spark 3.5."""
        resp = await SlayerQueryEngine(storage=_spark_spine_storage).execute(spine_query(
            metrics=[spine_metric("count(orders.id)", "n")], granularity="day",
            date_range=["2025-01-01", "2025-02-09"],
        ), data_source="sp")
        assert len(resp.data) == 40, resp.sql
        assert "RECURSIVE" not in (resp.sql or "").upper(), resp.sql

    @pytest.mark.parametrize("size", [1, 10_000, 25_001])
    def test_integer_sequence(self, spark_server: Server, size: int) -> None:
        sequence = dialect_for_ds_type("spark").build_integer_sequence(size=size).sql(dialect="spark")
        assert "RECURSIVE" not in sequence.upper(), sequence
        rows = _run(spark_server, [f"SELECT count(*), count(DISTINCT i), min(i), max(i) FROM ({sequence}) AS s"])
        assert [tuple(r) for r in rows] == [(size, size, 0, size - 1)]


# ---------------------------------------------------------------------------
# One logical bucket type; a DATE meeting a TIMESTAMP reads as midnight
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_logical_types_storage(spark_server: Server,
                                 tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, logical_type_statements("spark")) as database:
        storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("spark_logical_types")))
        base = _datasource(*spark_server, schema_name=database)
        run_sync(storage.save_datasource(logical_type_granularities(base, name="sp_lt")))
        for model in logical_type_datasets(data_source="sp_lt"):
            run_sync(storage.save_dataset(model))
        yield storage


class TestSparkLogicalTypes:
    async def test_bucket_matrix(self, _spark_logical_types_storage: YAMLStorage) -> None:
        engine = SlayerQueryEngine(storage=_spark_logical_types_storage)
        await check_bucket_matrix(engine, backend="spark", data_source="sp_lt")

    async def test_mixed_date_timestamp(self, _spark_logical_types_storage: YAMLStorage) -> None:
        await check_mixed(SlayerQueryEngine(storage=_spark_logical_types_storage), backend="spark", data_source="sp_lt")


# ---------------------------------------------------------------------------
# Reserved aliases
# ---------------------------------------------------------------------------


def _statement_fails(server: Server, database: str) -> Any:
    def fails(sql: str) -> bool:
        try:
            _run(server, [sql], database=database)
        except Exception:
            return True
        return False

    return fails


def test_every_spark_alias_failure_is_quoted(spark_server: Server) -> None:
    with _seeded_database(spark_server, ["CREATE TABLE kw_probe (a INT) USING parquet"]) as database:
        assert unquoted_alias_failures(
            dialect="spark", words=keyword_universe(SPARK_KEYWORDS), table="kw_probe", column="a",
            fails=_statement_fails(spark_server, database), workers=8,
        ) == []


# ---------------------------------------------------------------------------
# Portable Mode-B library (spec: queries/scalar-functions › Spark runs the whole library; Coercion runs on Spark)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_dev2120_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    seed = [
        *dev2120_table_statements(LIB, dialect="spark"),
        "CREATE TABLE amounts (id INT, amount_txt STRING) USING parquet",
        "INSERT INTO amounts VALUES (1, '250'), (2, '7'), (3, 'n/a')",
    ]
    with _seeded_database(spark_server, seed) as database:
        yield _storage(
            str(tmp_path_factory.mktemp("spark_dev2120")), _datasource(*spark_server, schema_name=database),
            [lib_dataset(data_source=_DS), SlayerDataset(name="amounts", source="amounts", primary_key=["id"], data_source=_DS, fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount_txt", expression="amount_txt", datatype=DataType.STRING)])],
        )


class TestSparkPortableLibrary:
    async def test_library(self, _spark_dev2120_storage: YAMLStorage) -> None:
        await check_library(SlayerQueryEngine(storage=_spark_dev2120_storage))

    async def test_text_compared_with_a_number(self, _spark_dev2120_storage: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_spark_dev2120_storage).execute(SlayerQuery.model_validate({
            "population": "amounts", "dimensions": ["amounts.id"], "filters": ["amounts.amount_txt > 100"],
        }))
        assert [int(r["amounts.id"]) for r in resp.data] == [1], resp.sql


# ---------------------------------------------------------------------------
# Window functions (spec: queries/window-functions › Spark runs the required windows and the windowed median
# and percentile)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_windows_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, window_statements("spark")) as database:
        yield _storage(
            str(tmp_path_factory.mktemp("spark_windows")), _datasource(*spark_server, schema_name=database),
            window_datasets(data_source=_DS),
        )


@pytest.fixture
def spark_windows(_spark_windows_storage: YAMLStorage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_spark_windows_storage)


class TestSparkWindows:
    @pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
    async def test_the_matrix(self, spark_windows: SlayerQueryEngine, case: WindowCase) -> None:
        await check_case(spark_windows, case)

    async def test_a_windowed_median(self, spark_windows: SlayerQueryEngine) -> None:
        resp = await spark_windows.execute(SlayerQuery.model_validate({
            "population": "orders", "distinct_dimension_values": False,
            "dimensions": ["orders.id", {"field": "MEDIAN(orders.amount) OVER ()", "alias": "v"}],
        }))
        assert resp.data, resp.sql
        assert {float(r["v"]) for r in resp.data} == {40.0}, resp.sql

    async def test_a_windowed_distinct_count_is_refused_unsent(self, spark_windows: SlayerQueryEngine,
                                                               spark_container: DockerContainer) -> None:
        before = len(_submitted(spark_container))
        query = SlayerQuery.model_validate({
            "population": "orders", "distinct_dimension_values": False,
            "dimensions": ["orders.id", {"field": "COUNT(DISTINCT orders.region) OVER ()", "alias": "v"}],
        })
        with pytest.raises(core_errors.SlayerError) as info:
            await spark_windows.execute(query)
        assert "COUNT" in str(info.value).upper(), info.value
        assert "Spark" in str(info.value), info.value
        assert not [s for s in _submitted(spark_container)[before:] if "OVER" in s.upper()]


# ---------------------------------------------------------------------------
# List fields (spec: models/list-columns, queries/list-functions, queries/list-children, aggregations/collect)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_lists(spark_server: Server,
                 tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[YAMLStorage, DatasourceConfig]]:
    statements = [*contractors_statements(dialect="spark"), *assignments_statements(dialect="spark"),
                  *mixed_numbers_statements(dialect="spark")]
    with _seeded_database(spark_server, statements) as database:
        ds = _datasource(*spark_server, schema_name=database)
        yield _storage(str(tmp_path_factory.mktemp("spark_lists")), ds,
                       [contractors_dataset(data_source=_DS), assignments_dataset(data_source=_DS),
                        mixed_numbers_dataset(data_source=_DS)]), ds


class TestSparkLists:
    async def test_lists(self, _spark_lists: tuple[YAMLStorage, DatasourceConfig]) -> None:
        """Spec: queries/list-functions › The list cases run on Spark; aggregations/collect › No collected values on
        Spark; models/list-columns › An element filter in a correlated position on Spark."""
        await check_lists(SlayerQueryEngine(storage=_spark_lists[0]), dialect="spark")

    async def test_mixed_numeric_lists(self, _spark_lists: tuple[YAMLStorage, DatasourceConfig]) -> None:
        await check_mixed_numbers(SlayerQueryEngine(storage=_spark_lists[0]))

    def test_list_columns_ingested(self, _spark_lists: tuple[YAMLStorage, DatasourceConfig]) -> None:
        """Spec: models/list-columns › A Spark array column ingests as a list."""
        model = _ingested(_spark_lists[1], "contractors")
        typed = {c.name: (c.datatype, c.element_type) for c in model.fields if c.name in ("skills", "scores")}
        assert typed == {"skills": (DataType.ARRAY, DataType.STRING), "scores": (DataType.ARRAY, DataType.INTEGER)}

    async def test_the_length_of_a_null_list_is_null(self, _spark_lists: tuple[YAMLStorage, DatasourceConfig]) -> None:
        """Spec: queries/scalar-functions › An empty or NULL list's length."""
        resp = await SlayerQueryEngine(storage=_spark_lists[0]).execute(SlayerQuery.model_validate({
            "population": "contractors", "distinct_dimension_values": False,
            "dimensions": ["contractors.id", {"field": "length(contractors.skills)", "alias": "n"}],
        }))
        got = {int(r["contractors.id"]): r["n"] for r in resp.data}
        assert got[4] is None, resp.sql  # a NULL list
        assert int(got[3]) == 0, resp.sql  # an empty list


# ---------------------------------------------------------------------------
# ARRAY_AGG (spec: aggregations/array-agg › ARRAY_AGG runs where the database can hold its value)
# ---------------------------------------------------------------------------

#: DATE, DECIMAL and TIMESTAMP elements; region N holds one row of NULLs.
_TYPED_SEED = [
    "CREATE TABLE typed (id INT, region STRING, day DATE, amt DECIMAL(10, 2), stamp TIMESTAMP_NTZ) USING parquet",
    "INSERT INTO typed VALUES (1, 'N', DATE '2025-01-02', 1.50, TIMESTAMP_NTZ '2025-01-02 10:00:00'), "
    "(2, 'N', NULL, NULL, NULL), (3, 'N', DATE '2025-01-01', 2.25, TIMESTAMP_NTZ '2025-01-01 08:30:00'), "
    "(4, 'S', DATE '2025-02-01', 3.00, TIMESTAMP_NTZ '2025-02-01 00:00:00')",
]


def _typed_dataset() -> SlayerDataset:
    return SlayerDataset(name="typed", source="typed", primary_key=["id"], data_source=_DS, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="region", datatype=DataType.STRING),
        DatasetField(name="day", datatype=DataType.DATE), DatasetField(name="amt", datatype=DataType.DECIMAL),
        DatasetField(name="stamp", datatype=DataType.DATETIME)])


@pytest.fixture(scope="module")
def _spark_array_agg(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, [*array_agg_statements(dialect="spark"), *_TYPED_SEED]) as database:
        yield _storage(str(tmp_path_factory.mktemp("spark_array_agg")), _datasource(*spark_server, schema_name=database),
                       [array_agg_orders(data_source=_DS), _typed_dataset()])


class TestSparkArrayAgg:
    async def test_same_value(self, _spark_array_agg: YAMLStorage) -> None:
        """Spec: aggregations/array-agg › Same value on every supporting database; Spark keeps NULL elements."""
        await check_array_agg(SlayerQueryEngine(storage=_spark_array_agg))

    async def test_typed_elements(self, _spark_array_agg: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_spark_array_agg).execute(SlayerQuery.model_validate({
            "population": "typed", "filters": ["typed.region = 'N'"], "metrics": [
                {"metric": "ARRAY_AGG(typed.day ORDER BY typed.day)", "alias": "d"},
                {"metric": "ARRAY_AGG(typed.amt ORDER BY typed.id)", "alias": "a"},
                {"metric": "ARRAY_AGG(typed.stamp ORDER BY typed.id)", "alias": "t"},
                {"metric": "ARRAY_AGG(typed.id ORDER BY typed.day DESC)", "alias": "i"}]}))
        [row] = resp.data
        assert {k: list(v) for k, v in row.items()} == {
            "d": [date(2025, 1, 1), date(2025, 1, 2), None],
            "a": [Decimal("1.50"), None, Decimal("2.25")],
            "t": [datetime(2025, 1, 2, 10), None, datetime(2025, 1, 1, 8, 30)],
            "i": [2, 1, 3],
        }, resp.sql
        assert all(isinstance(v, Decimal) for v in row["a"] if v is not None), row

    async def test_list_functions_over_the_result(self, _spark_array_agg: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_spark_array_agg).execute(SlayerQuery.model_validate(array_agg_body(
            "length(ARRAY_AGG(orders.status))", "contains(ARRAY_AGG(orders.status), 'open')")))
        assert {r["r"]: (int(r["v0"]), bool(r["v1"])) for r in resp.data} == {"N": (2, True), "S": (1, False)}

    async def test_a_later_stage_reads_the_list_column(self, _spark_array_agg: YAMLStorage) -> None:
        resp = await SlayerQueryEngine(storage=_spark_array_agg).execute([
            SlayerQuery.model_validate({"name": "s", **array_agg_body("ARRAY_AGG(orders.status)")}),
            SlayerQuery.model_validate({
                "population": "s", "distinct_dimension_values": False,
                "dimensions": [{"field": "s.r", "alias": "r"}, {"field": "length(s.v0)", "alias": "n"},
                               {"field": "contains(s.v0, 'paid')", "alias": "p"}]}),
        ])
        assert {r["r"]: (int(r["n"]), bool(r["p"])) for r in resp.data} == {"N": (2, True), "S": (1, False)}


# ---------------------------------------------------------------------------
# Exact decimals (spec: queries/exact-decimals › Decimals are exact on Spark and Databricks)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_big(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, decimal_statements("spark")) as database:
        yield _storage(str(tmp_path_factory.mktemp("spark_big")), _datasource(*spark_server, schema_name=database),
                       [big_dataset(data_source=_DS)])


class TestSparkExactDecimals:
    async def test_the_decimal_scenarios(self, _spark_big: YAMLStorage) -> None:
        """Spec: queries/exact-decimals › The decimal scenarios on Spark."""
        await check_decimal_scenarios(SlayerQueryEngine(storage=_spark_big), dialect="spark")

    async def test_a_quotient_past_38_digits(self, _spark_big: YAMLStorage) -> None:
        """Spec: queries/exact-decimals › A quotient past 38 digits."""
        resp = await SlayerQueryEngine(storage=_spark_big).execute(SlayerQuery.model_validate({
            "population": "big", "metrics": [
                {"metric": "round(sum(big.amount) / sum(big.small), 2)", "alias": "r"},
                {"metric": "sum(big.amount)", "alias": "s"}]}))
        [row] = resp.data
        assert isinstance(row["r"], Decimal), (row, resp.sql)
        assert row["r"] == Decimal("860926004270192.98"), (row, resp.sql)
        assert isinstance(row["s"], Decimal), (row, resp.sql)
        assert row["s"] == SUM_AMOUNT, (row, resp.sql)


# ---------------------------------------------------------------------------
# A warm statement costs one request
# ---------------------------------------------------------------------------


async def test_no_session_option_but_the_timeout_and_no_version_read(
    spark_env: SlayerQueryEngine, spark_container: DockerContainer,
) -> None:
    """Spec: queries/scalar-functions › Spark SQL holds under both ANSI settings (no session option, no version read)."""
    before = len(_submitted(spark_container))
    await _count(spark_env, "orders.total > 100")
    await spark_env.execute(SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "median(orders.total)", "alias": "p50"}, {"metric": "collect(orders.status)", "alias": "c"}],
        "time_dimensions": [{"field": "orders.created_at", "granularity": "day"}],
    }))
    sent = _submitted(spark_container)[before:]
    assert sent, "no statement reached the server"
    options = [s for s in sent if s.lstrip().upper().startswith(("SET", "RESET")) and _TIMEOUT_SETTING not in s]
    assert options == [], options
    assert not [s for s in sent if re.search(r"\bversion\s*\(|spark_version|SET\s+-v", s, flags=re.IGNORECASE)], sent


@pytest.mark.parametrize("path", PATHS)
def test_warm_statement_costs_one_request(spark_server: Server, spark_container: DockerContainer, path: str) -> None:
    before = len(_submitted(spark_container))
    run_three(
        SlayerSQLClient(datasource=_datasource(*spark_server, schema_name="default")), path=path,
        sql=lambda marker: f"SELECT '{marker}' AS m",
    )
    assert_one_request_each(_submitted(spark_container)[before:])


# ---------------------------------------------------------------------------
# Time zones (spec: queries/time-zones › Executed on Spark)
# ---------------------------------------------------------------------------

#: A New York daylight-time order, whose UTC offset differs from the 1970 origin's.
_TZ_SUMMER_ROWS = {5: (50.0, "2025-07-15 16:00:00", "2025-07-15 09:00:00", "2025-07-15")}


@pytest.fixture(scope="module")
def spark_tz_server(spark_image: str) -> Iterator[Server]:
    """A server whose session zone is not UTC."""
    with _thrift_server(spark_image, conf=[f"spark.sql.session.timeZone={_SESSION_ZONE}"]) as container:
        yield _started(container)


def _tz_env(server: Server, tmp_path: Path, *, rows: dict[int, tuple[float, str, str, str]]
            ) -> Generator[SlayerQueryEngine]:
    with _seeded_database(server, tz_statements(rows=rows)) as database:
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        run_sync(storage.save_datasource(DatasourceConfig.model_validate({
            **_datasource(*server, schema_name=database).model_dump(), "name": TZ_DS, "time_zone": "UTC",
        })))
        for model in (tz_orders_dataset(), orders_naive_instant_dataset(), tz_marks_dataset()):
            run_sync(storage.save_dataset(model))
        yield SlayerQueryEngine(storage=storage)


@pytest.fixture
def spark_tz_env(spark_tz_server: Server, tmp_path: Path) -> Generator[SlayerQueryEngine]:
    yield from _tz_env(spark_tz_server, tmp_path, rows=TZ_ROWS)


@pytest.fixture
def spark_tz_summer_env(spark_tz_server: Server, tmp_path: Path) -> Generator[SlayerQueryEngine]:
    yield from _tz_env(spark_tz_server, tmp_path, rows=_TZ_SUMMER_ROWS)


def _zoned(**fields: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "orders", "time_zone": TZ_NY, **fields})


class TestSparkTimeZones:
    async def test_the_session_zone_is_not_utc(self, spark_tz_server: Server) -> None:
        assert _run(spark_tz_server, ["SELECT current_timezone()"]) == [(_SESSION_ZONE,)]

    @pytest.mark.parametrize("field", ["ordered_at", "paid_at"])
    async def test_local_day(self, spark_tz_env: SlayerQueryEngine, field: str) -> None:
        resp = await spark_tz_env.execute(_zoned(
            metrics=[{"metric": "sum(orders.amount)", "alias": "s"}],
            time_dimensions=[{"field": f"orders.{field}", "granularity": "day"}]))
        got = {tz_day(r[f"orders.{field}"]): float(r["s"]) for r in resp.data}
        assert got == {tz_local(i, TZ_NY).date(): tz_amount(i) for i in TZ_ROWS}, resp.sql

    async def test_a_filter_literal_is_zoned(self, spark_tz_env: SlayerQueryEngine) -> None:
        resp = await spark_tz_env.execute(_zoned(dimensions=["orders.id"],
                                                 filters=["orders.ordered_at in '2024-12-31'"]))
        assert {int(r["orders.id"]) for r in resp.data} == {1}, resp.sql
        assert "TIMESTAMP_NTZ" in (resp.sql or ""), resp.sql

    async def test_a_date_range_is_zoned(self, spark_tz_env: SlayerQueryEngine) -> None:
        resp = await spark_tz_env.execute(_zoned(
            metrics=[{"metric": "sum(orders.amount)", "alias": "s"}],
            time_dimensions=[{"field": "orders.ordered_at", "granularity": "day",
                              "date_range": ["2025-01-01", "2025-01-31"]}]))
        got = {tz_day(r["orders.ordered_at"]): float(r["s"]) for r in resp.data}
        assert got == {tz_local(2, TZ_NY).date(): 20.0, tz_local(3, TZ_NY).date(): 30.0}, resp.sql

    async def test_epoch_reads_the_query_zone_wall_clock(self, spark_tz_env: SlayerQueryEngine) -> None:
        resp = await spark_tz_env.execute(_zoned(
            dimensions=["orders.id", {"field": "date_part('epoch', orders.ordered_at)", "alias": "e"}]))
        got = {int(r["orders.id"]): float(r["e"]) for r in resp.data}
        assert got == {i: (tz_local(i, TZ_NY) - datetime(1970, 1, 1)).total_seconds() for i in TZ_ROWS}, resp.sql

    async def test_epoch_reads_a_daylight_time_wall_clock(self, spark_tz_summer_env: SlayerQueryEngine) -> None:
        """16:00 UTC on 15 July is 12:00 EDT: the epoch is of 12:00, though the 1970 origin is EST."""
        resp = await spark_tz_summer_env.execute(_zoned(
            dimensions=["orders.id", {"field": "date_part('epoch', orders.ordered_at)", "alias": "e"}]))
        wall = tz_to_zone(datetime.fromisoformat(_TZ_SUMMER_ROWS[5][1]), TZ_NY)
        assert wall == datetime(2025, 7, 15, 12, 0)
        assert [float(r["e"]) for r in resp.data] == [(wall - datetime(1970, 1, 1)).total_seconds()], resp.sql

    async def test_a_converted_value_meets_a_civil_one_as_wall_clocks(self, spark_tz_env: SlayerQueryEngine) -> None:
        resp = await spark_tz_env.execute(_zoned(
            dimensions=["orders.id", {"field": "greatest(orders.ordered_at, orders.local_slot)", "alias": "v"}],
            filters=["orders.ordered_at < orders.local_slot"]))
        got = {int(r["orders.id"]): tz_naive(r["v"]) for r in resp.data}
        slots = {i: datetime.fromisoformat(TZ_ROWS[i][2]) for i in TZ_ROWS}
        assert got == {i: slots[i] for i in TZ_ROWS if tz_local(i, TZ_NY) < slots[i]}, resp.sql

    async def test_derived_timestamps_keep_the_query_zone_wall_clock(self, spark_tz_env: SlayerQueryEngine) -> None:
        later = [DatasetField.model_validate({"name": f"{src}_later", "expression": f"{src} + INTERVAL 1 HOUR",
                                              "datatype": datatype})
                 for src, datatype in (("ordered_at", "DateTime"), ("paid_at", "DateTimeTz"))]
        await spark_tz_env.storage.save_dataset(tz_orders_dataset(extra_fields=later))
        resp = await spark_tz_env.execute(_zoned(
            dimensions=["orders.id", "orders.ordered_at_later", "orders.paid_at_later"]))
        # Hours added across a DST transition differ by dialect: stay away from one.
        expected = {i: tz_local(i, TZ_NY) + timedelta(hours=1) for i in TZ_ROWS
                    if (tz_local(i, TZ_NY) + timedelta(hours=1)).date() != date(2025, 3, 9)}
        for name in ("ordered_at_later", "paid_at_later"):
            got = {int(r["orders.id"]): tz_naive(r[f"orders.{name}"]) for r in resp.data}
            assert {i: v for i, v in got.items() if i in expected} == expected, resp.sql

    async def test_instant_typing_changes_nothing_without_a_zone(self, spark_tz_env: SlayerQueryEngine) -> None:
        """Spec: queries/time-zones › A query without a zone is unchanged."""
        for zoned, naive in zip(instant_typing_queries("orders"), instant_typing_queries("orders_naive")):
            got, want = await spark_tz_env.execute(zoned), await spark_tz_env.execute(naive)
            assert row_values(got) == row_values(want), got.sql

    async def test_zone_columns_ingest_by_their_kind(self, spark_tz_env: SlayerQueryEngine) -> None:
        ds = await spark_tz_env.storage.get_datasource(TZ_DS)
        assert ds is not None
        (orders,) = await _ingest(ds, include_tables=["orders"])
        typed = {f.name: f.datatype for f in orders.fields}
        assert (typed["ordered_at"], typed["paid_at"]) == (DataType.DATETIME, DataType.DATETIME_TZ)


# ---------------------------------------------------------------------------
# Time of day (spec: queries/time-of-day): held as canonical text
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_shifts_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    seed = [
        *(f"CREATE TABLE {table} (id INT, starts_at STRING, label STRING) USING parquet"
          for table in ("shifts", "odd_shifts")),
        "INSERT INTO shifts VALUES (1, '09:30:00', 'a'), (2, '17:00:00.250', 'b'), (3, NULL, 'c')",
        "INSERT INTO odd_shifts VALUES (1, 'noon', 'x')",
        "CREATE TABLE stamps (id INT, ordered_at TIMESTAMP_NTZ) USING parquet",
        "INSERT INTO stamps VALUES (1, TIMESTAMP_NTZ '2025-01-01 03:30:00.5')",
    ]
    with _seeded_database(spark_server, seed) as database:
        yield _storage(
            str(tmp_path_factory.mktemp("spark_shifts")), _datasource(*spark_server, schema_name=database), [
                *(SlayerDataset(name=table, source=table, primary_key=["id"], data_source=_DS, fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER),
                    DatasetField(name="starts_at", datatype=DataType.TIME),
                    DatasetField(name="label", datatype=DataType.STRING)]) for table in ("shifts", "odd_shifts")),
                SlayerDataset(name="stamps", source="stamps", primary_key=["id"], data_source=_DS, fields=[
                    DatasetField(name="id", datatype=DataType.INTEGER),
                    DatasetField(name="ordered_at", datatype=DataType.DATETIME)]),
            ])


@pytest.fixture
def shifts_env(_spark_shifts_storage: YAMLStorage) -> SlayerQueryEngine:
    return SlayerQueryEngine(storage=_spark_shifts_storage)


def _shift_query(**fields: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "shifts", **fields})


async def _shift_value(engine: SlayerQueryEngine, expression: str, *, population: str = "shifts") -> tuple[Any, str]:
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": population, "dimensions": [{"field": expression, "alias": "v"}],
        "filters": [f"{population}.id = 1"]}))
    assert len(resp.data) == 1, resp.sql
    return resp.data[0]["v"], resp.sql or ""


def _names_a_time_type(sql: str) -> bool:
    return bool(re.search(r"\bAS\s+TIME\b|\bTIME\s*'", sql, flags=re.IGNORECASE))


class TestSparkTimeOfDay:
    async def test_a_text_column_is_a_time_of_day(self, shifts_env: SlayerQueryEngine) -> None:
        """Spec: queries/time-of-day › Spark text."""
        rows = await shifts_env.execute(_shift_query(dimensions=["shifts.id", "shifts.starts_at"]))
        ends = await shifts_env.execute(_shift_query(metrics=[{"metric": "min(shifts.starts_at)", "alias": "lo"},
                                                              {"metric": "max(shifts.starts_at)", "alias": "hi"}]))
        late = await shifts_env.execute(_shift_query(dimensions=["shifts.id"], filters=["shifts.starts_at >= '10:00'"]))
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
        ("date_part('hour', TIME '10:30:00')", 10),
        ("date_part('hour', shifts.starts_at)", 9), ("EXTRACT(MINUTE FROM shifts.starts_at)", 30),
        ("SECOND(TIME '10:30:45')", 45), ("CAST(shifts.starts_at AS VARCHAR)", "09:30:00"),
        ("CAST(TIME '10:30:00.5' AS VARCHAR)", "10:30:00.5"),
    ])
    async def test_a_construct(self, shifts_env: SlayerQueryEngine, expression: str, expected: Any) -> None:
        """Spec: queries/time-of-day › One value on Spark."""
        got, sql = await _shift_value(shifts_env, expression)
        assert not _names_a_time_type(sql), sql
        if isinstance(expected, int):
            assert int(got) == expected
            return
        assert type(got) is type(expected), (got, expected)
        assert got == expected

    async def test_a_timestamp_cast_to_a_time_of_day(self, shifts_env: SlayerQueryEngine) -> None:
        """Spec: queries/time-of-day › A timestamp cast to a time of day on Spark."""
        cast = "CAST(stamps.ordered_at AS TIME)"
        value, sql = await _shift_value(shifts_env, cast, population="stamps")
        assert value == time(3, 30, 0, 500000), sql
        seconds, _ = await _shift_value(shifts_env, f"date_part('second', {cast})", population="stamps")
        assert int(seconds) == 0

    async def test_the_clock(self, shifts_env: SlayerQueryEngine) -> None:
        """Spec: queries/time-of-day › The clock on Spark."""
        resp = await shifts_env.execute(_shift_query(
            dimensions=[{"field": "CURRENT_TIME", "alias": "ct"}, {"field": "current_time()", "alias": "fn"}],
            filters=["shifts.id = 1"]))
        [row] = resp.data
        assert type(row["ct"]) is time, row
        assert row["ct"] == row["fn"], row

    async def test_text_naming_no_time_fails_the_query(self, shifts_env: SlayerQueryEngine) -> None:
        """Spec: queries/time-of-day › Non-time text on Spark."""
        query = SlayerQuery.model_validate({"population": "odd_shifts", "dimensions": ["odd_shifts.starts_at"]})
        with pytest.raises(core_errors.SlayerError) as info:
            await shifts_env.execute(query)
        assert "odd_shifts.starts_at" in str(info.value)
        assert "noon" in str(info.value)


#: A session zone whose 2025 daylight-saving gap skips the seeded naive time.
_GAP_ZONE = "America/New_York"


@pytest.fixture(scope="module")
def _spark_gap(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[SlayerQueryEngine, str]]:
    seed = ["CREATE TABLE gap_stamps (id INT, ordered_at TIMESTAMP_NTZ) USING parquet",
            "INSERT INTO gap_stamps VALUES (1, TIMESTAMP_NTZ '2025-03-09 02:30:45.1')"]
    with _seeded_database(spark_server, seed) as database:
        storage = _storage(str(tmp_path_factory.mktemp("spark_gap")), _datasource(*spark_server, schema_name=database), [
            SlayerDataset(name="gap_stamps", source="gap_stamps", primary_key=["id"], data_source=_DS, fields=[
                DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="ordered_at", datatype=DataType.DATETIME)])])
        yield SlayerQueryEngine(storage=storage), database


async def _in_the_gap_zone(server: Server, gap: tuple[SlayerQueryEngine, str], **fields: Any) -> tuple[tuple[Any, ...], str]:
    """The one row SLayer's SQL for ``fields`` returns in a session of :data:`_GAP_ZONE`."""
    engine, database = gap
    dry = await engine.execute(SlayerQuery.model_validate({"population": "gap_stamps", **fields}), dry_run=True)
    assert dry.sql is not None
    [row] = _run(server, [f"SET spark.sql.session.timeZone={_GAP_ZONE}", dry.sql], database=database)
    return row, dry.sql


class TestSparkDaylightSavingGap:
    async def test_buckets_keep_the_civil_time(self, spark_server: Server,
                                               _spark_gap: tuple[SlayerQueryEngine, str]) -> None:
        """Spec: queries/date-functions › A naive time in a daylight-saving gap."""
        row, sql = await _in_the_gap_zone(spark_server, _spark_gap, time_dimensions=[
            {"field": "gap_stamps.ordered_at", "granularity": g} for g in ("second", "minute", "hour")])
        assert sorted(row) == [datetime(2025, 3, 9, 2), datetime(2025, 3, 9, 2, 30), datetime(2025, 3, 9, 2, 30, 45)], sql

    async def test_a_time_of_day_cast_keeps_the_clock(self, spark_server: Server,
                                                      _spark_gap: tuple[SlayerQueryEngine, str]) -> None:
        """Spec: queries/time-of-day › A timestamp cast in a daylight-saving gap on Spark."""
        row, sql = await _in_the_gap_zone(spark_server, _spark_gap, dimensions=[
            {"field": "CAST(gap_stamps.ordered_at AS TIME)", "alias": "v"}])
        assert row == ("02:30:45.100000",), sql


# ---------------------------------------------------------------------------
# TLS: the certificate names "localhost" and is signed by a private CA
# ---------------------------------------------------------------------------


def _keystore(pki: Pki, path: Path) -> Path:
    key = serialization.load_pem_private_key(pki.key_pem.encode(), password=None)
    assert isinstance(key, ec.EllipticCurvePrivateKey)
    cert = x509.load_pem_x509_certificate(pki.cert_pem.encode())
    path.write_bytes(pkcs12.serialize_key_and_certificates(
        name=b"spark", key=key, cert=cert, cas=None,
        encryption_algorithm=serialization.BestAvailableEncryption(_KEYSTORE_PASSWORD.encode()),
    ))
    path.chmod(0o644)
    return path


@pytest.fixture(scope="module")
def tls_server(spark_image: str, tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Pki, int]]:
    pki = make_pki(server_hosts=["localhost"])
    keystore = _keystore(pki, tmp_path_factory.mktemp("spark_tls") / "keystore.p12")
    container = _thrift_server(
        spark_image, "hive.server2.use.SSL=true", f"hive.server2.keystore.path={_KEYSTORE}",
        f"hive.server2.keystore.password={_KEYSTORE_PASSWORD}",
    ).with_volume_mapping(str(keystore), _KEYSTORE, mode="ro")
    with container:
        host, port = _started(container)
        if host != "localhost":
            skip_unavailable(f"the TLS checks need the container reachable as localhost, not {host!r}")
        yield pki, port


def _tls_probe(ds: DatasourceConfig) -> None:
    client = SlayerSQLClient(ds)
    try:
        client.execute_sync("SELECT 1 AS one")
    finally:
        client.close()


def test_spark_over_tls_accepts_a_private_ca(tls_server: tuple[Pki, int]) -> None:
    pki, port = tls_server
    _tls_probe(_datasource("localhost", port, tls=True, ca_certificate=pki.ca_pem))


def test_spark_over_tls_rejects_a_certificate_for_another_host(tls_server: tuple[Pki, int]) -> None:
    pki, port = tls_server
    ds = _datasource("127.0.0.1", port, tls=True, ca_certificate=pki.ca_pem)
    with pytest.raises(SqlClientError, match="(?i)certificate|hostname|ssl"):
        _tls_probe(ds)


def test_spark_over_tls_rejects_an_untrusted_ca(tls_server: tuple[Pki, int]) -> None:
    _, port = tls_server
    ds = _datasource("localhost", port, tls=True)
    with pytest.raises(SqlClientError, match="(?i)certificate|ssl"):
        _tls_probe(ds)


# ---------------------------------------------------------------------------
# LDAP sign-in: a wrong password fails cleanly
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def ldap_server(spark_image: str) -> Iterator[Server]:
    with Network() as network:
        ldap = (
            DockerContainer(_LDAP_IMAGE)
            .with_env("LDAP_DOMAIN", "example.org").with_env("LDAP_ADMIN_PASSWORD", _LDAP_PASSWORD)
            .with_network(network).with_network_aliases("ldap")
        )
        with ldap:
            wait_for_logs(ldap, "slapd starting", timeout=120)
            spark = _thrift_server(
                spark_image, "hive.server2.authentication=LDAP",
                "hive.server2.authentication.ldap.url=ldap://ldap:389",
                "hive.server2.authentication.ldap.userDNPattern=cn=%s,dc=example,dc=org",
            ).with_network(network)
            with spark:
                yield _started(spark)


def test_spark_signs_in_through_ldap(ldap_server: Server) -> None:
    _tls_probe(_datasource(*ldap_server, auth_mechanism="ldap", username="admin", password=_LDAP_PASSWORD))


def test_a_wrong_ldap_password_fails_cleanly(ldap_server: Server) -> None:
    ds = _datasource(*ldap_server, name="spark_wrong", auth_mechanism="ldap", username="admin", password="wrong")
    assert_fails_cleanly(ds, probe="SELECT 1 AS one")


# --------------------------------------------------------------------------- #
# Reflected nullability and enforced_not_null (models/fk-ingestion; narrowed: Spark holds no unique key and enforces
# no NOT NULL, and its DESCRIBE states no nullability)
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def non_null_ds(spark_server: Server) -> Iterator[DatasourceConfig]:
    with _seeded_database(spark_server, [non_null_ddl("nn_people", text="STRING", integer="INT", keys=False)]) as db:
        yield _datasource(*spark_server, schema_name=db)


class TestSparkNonNullIngestion(NonNullIngestionChecks):
    seed = NonNullSeed(keys=False, stated=False)


# ---------------------------------------------------------------------------
# Conditioned relationships (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › The
# boundary instant)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _spark_conditioned_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, conditioned_statements("spark")) as database:
        yield _storage(
            str(tmp_path_factory.mktemp("spark_conditioned")), _datasource(*spark_server, schema_name=database),
            conditioned_datasets(data_source=_DS),
        )


class TestSparkConditionedRelationships:
    async def test_tier_at_sale_tier_now_and_as_of(self, _spark_conditioned_storage: YAMLStorage) -> None:
        await check_tiers(SlayerQueryEngine(storage=_spark_conditioned_storage))

    async def test_a_joined_alias_hop_into_a_query_backed_dataset(self, _spark_conditioned_storage: YAMLStorage) -> None:
        await check_query_backed_hop(SlayerQueryEngine(storage=_spark_conditioned_storage))

    async def test_the_boundary_instant_joins_no_version(self, _spark_conditioned_storage: YAMLStorage) -> None:
        await check_boundary(SlayerQueryEngine(storage=_spark_conditioned_storage))

    async def test_the_level_in_effect_at_a_step(self, _spark_conditioned_storage: YAMLStorage) -> None:
        await check_points(SlayerQueryEngine(storage=_spark_conditioned_storage))

    @pytest.mark.parametrize("zone", ["UTC", "America/Los_Angeles", "Asia/Tokyo"])
    def test_the_greatest_timestamps_read_in_every_session_zone(self, spark_server: Server, zone: str) -> None:
        dialect = dialect_for_ds_type("spark")
        naive, zoned = (dialect.greatest_value(t).sql(dialect="spark") for t in (DataType.DATETIME, DataType.DATETIME_TZ))
        rows = _run(spark_server, [f"SET spark.sql.session.timeZone={zone}",
                                   f"SELECT CAST('2025-01-01' AS TIMESTAMP_NTZ) < COALESCE(NULL, {naive}), "
                                   f"CAST('2025-01-01T00:00:00Z' AS TIMESTAMP) < COALESCE(NULL, {zoned})"])
        assert rows == [(True, True)], (zone, naive, zoned, rows)

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _spark_to_many_storage(spark_server: Server, tmp_path_factory: pytest.TempPathFactory) -> Iterator[YAMLStorage]:
    with _seeded_database(spark_server, to_many_statements("spark")) as database:
        yield _storage(
            str(tmp_path_factory.mktemp("spark_to_many")), _datasource(*spark_server, schema_name=database),
            to_many_datasets(data_source=_DS),
        )


class TestSparkToManyRestrictions:
    @pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
    async def test_a_restriction_across_a_to_many_relationship(self, _spark_to_many_storage: YAMLStorage,
                                                               name: str) -> None:
        await run_scenario(SlayerQueryEngine(storage=_spark_to_many_storage), name)
