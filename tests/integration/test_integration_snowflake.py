"""Live integration tests for Snowflake.

Skip-by-default: requires ``snowflake-connector-python``, ``snowflake-sqlalchemy``,
and a ``~/.snowflake/connections.toml`` profile named ``slayer_test`` (override
with ``$SLAYER_SNOWFLAKE_CONNECTION``).

The session-scoped fixture creates a uniquely-named transient schema, seeds the
standard orders / customers / products / regions tables (with FK ``REFERENCES``
clauses — Snowflake stores them informationally, the Inspector returns them,
auto-ingestion discovers relationships), runs the full test matrix, and drops the
schema on teardown. A ``SELECT 1`` warm-up runs once at fixture entry to
absorb warehouse-suspend latency.
"""

import asyncio
import os
import pathlib
import tomllib
import uuid
from typing import Any, NoReturn, cast

import pytest
import sqlalchemy as sa
import sqlglot
from sqlalchemy import event
from sqlalchemy.pool import QueuePool

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, RelationshipCardinality, TimeGranularity
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import (
    DatasetField,
    DatasourceConfig,
    DatasetRelationship,
    SlayerDataset,
)
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.live_schema.schema_drift import IdempotentIngestResult, validate_datasource
from slayer.live_schema.schema_scope import SchemaContext, resolve_ingest_scope
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.importers.column_types import LiveDatasource, LiveSource
from slayer.database import client, engine_factory
from slayer.database.client import ResultColumnType
from slayer.sql.dialects import SnowflakeDialect
from slayer.sql.dialects.reflection import SchemaLocation, TableLocation
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._array_agg_fixtures import body as array_agg_body
from tests._array_agg_fixtures import check_array_agg
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._array_agg_fixtures import orders_statements as array_agg_statements
from tests._cast_fixtures import check_author_casts, check_try_cast_targets
from tests._non_null_ingestion import NonNullIngestionChecks, non_null_ddl
from tests._dotted_schema import (
    ORDER_ROWS,
    TABLE_COMMENT,
    DottedSchemaChecks,
    Seed,
    check_answers_without_drift,
    dotted_orders,
    sql_client,
)
from tests._engine_helpers import owned_query_engine
from tests._dev1737_fixtures import (
    DT,
    DateCase,
    assert_case,
    dt_dataset,
    matrix_cases,
    matrix_query,
    server_table_statements,
)
from tests._dev2120_fixtures import (
    DOCS_ROWS,
    LIB,
    check_library,
    check_native_json,
    contractors_dataset,
    contractors_statements,
    lib_dataset,
    server_literal,
    server_table_statements as dev2120_table_statements,
)
from tests._dev2018_fixtures import (
    check_bucket_matrix,
    check_mixed,
    server_datasets as logical_type_datasets,
    server_statements as logical_type_statements,
    with_granularities as logical_type_granularities,
)
from tests._dev2137_fixtures import assignments_dataset, assignments_statements, check_lists
from tests.integration._conditioned_suite import (
    TABLE_PREFIX as CONDITIONED_PREFIX,
    check_boundary,
    check_parity,
    check_points,
    check_query_backed_hop,
    check_tiers,
    server_statements as conditioned_statements,
    suite_datasets as conditioned_datasets,
    suite_tables as conditioned_tables,
)
from tests._to_many_restrictions import (
    SCENARIOS as TO_MANY_SCENARIOS,
    TABLE_PREFIX as TO_MANY_PREFIX,
    TABLES as TO_MANY_TABLES,
    run_scenario,
    server_statements as to_many_statements,
    suite_datasets as to_many_datasets,
)
from tests._list_mixed_numbers import check_mixed_numbers, mixed_numbers_dataset, mixed_numbers_statements
from tests.integration import _column_names as column_names_fixture
from tests.integration._dollar_names import (
    DOLLAR_SCHEMA_ROWS,
    EXACT_ROWS,
    FOLDED_ROWS,
    DollarSeed,
    check_dollar_default_schema,
    check_dollar_schema,
    check_dollar_table,
    check_quoted_dollar_name,
)
from tests.integration._json_cells import check_json_cells
from tests.integration._one_request import MARKERS, PATHS, assert_one_request_each, run_three
from tests.integration import _dev2458_matrix as dev2458
from tests import _dev2530_fixtures as dev2530
from tests._dev2457_matrix import WindowCase, check_case as check_window_case
from tests._reserved_alias_probe import (
    SNOWFLAKE_KEYWORDS,
    keyword_universe,
    sa_statement_fails,
    unquoted_alias_failures,
)

# Skip the entire module if the snowflake extras aren't installed.
pytest.importorskip("snowflake.connector")
pytest.importorskip("snowflake.sqlalchemy")

import snowflake.connector  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
import snowflake.connector.errors as sf_errors  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from snowflake.connector.errors import ProgrammingError  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

_TOML_PATH = pathlib.Path("~/.snowflake/connections.toml").expanduser()
_CONNECTION_NAME = os.environ.get("SLAYER_SNOWFLAKE_CONNECTION", "slayer_test")
# Set by CI when the secret is present: an unreachable Snowflake fails instead of skipping.
_REQUIRED = os.environ.get("SLAYER_SNOWFLAKE_REQUIRED") == "1"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not _TOML_PATH.is_file() and not _REQUIRED,
        reason=f"{_TOML_PATH} not present; skipping Snowflake live tests",
    ),
]


def _load_profile() -> dict:
    """Read the named profile from connections.toml. Returns {} if the
    profile is absent; tests using this surface their own skip reason."""
    if not _TOML_PATH.is_file():
        return {}
    with open(_TOML_PATH, "rb") as f:
        data = tomllib.load(f)
    profile = data.get(_CONNECTION_NAME)
    if not isinstance(profile, dict):
        return {}
    return profile


def _unavailable(reason: str) -> NoReturn:
    if _REQUIRED:
        pytest.fail(reason)
    pytest.skip(reason)


def _profile_or_skip() -> dict:
    profile = _load_profile()
    if not profile:
        _unavailable(
            f"Snowflake profile '{_CONNECTION_NAME}' not found in {_TOML_PATH}; "
            f"set $SLAYER_SNOWFLAKE_CONNECTION or add a [{_CONNECTION_NAME}] profile."
        )
    return profile


@pytest.fixture(scope="session")
def sf_transient_schema():
    """Session-scoped: a uniquely-named transient schema created on the
    connection_name profile's default database. Returns the schema name.
    Teardown drops the schema.

    Transient schemas have no Fail-safe (cheap), and per-test isolation isn't
    needed because the integration suite is sequential. A session-scoped
    schema saves N*setup cost across the suite.

    Teardown safety: ``cur`` and ``schema_name`` are bound BEFORE entering
    the try block so the finally clause can rely on them existing even when
    early setup fails (e.g., cursor creation, USE WAREHOUSE permission denied).
    """
    profile = _profile_or_skip()
    try:
        conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    except Exception as exc:
        _unavailable(f"Could not connect to Snowflake via '{_CONNECTION_NAME}': {exc}")
        return  # for type checkers
    schema_name = f"SLAYER_TEST_{uuid.uuid4().hex[:12].upper()}"
    db_name = profile.get("database")
    warehouse = profile.get("warehouse")
    cur = conn.cursor()  # bind before any operation so the finally has it
    schema_created = False
    try:
        # Warehouse warm-up before any timeout-sensitive assertions.
        if warehouse:
            cur.execute(f"USE WAREHOUSE {warehouse}")
        cur.execute("SELECT 1")
        cur.fetchall()
        if db_name:
            cur.execute(f"USE DATABASE {db_name}")
        cur.execute(f"CREATE TRANSIENT SCHEMA {schema_name}")
        schema_created = True
        cur.execute(f"USE SCHEMA {schema_name}")
        # Seed schema — Snowflake-flavored types.
        cur.execute("""
            CREATE TABLE regions (
                id NUMBER(38,0) PRIMARY KEY,
                name TEXT NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE customers (
                id NUMBER(38,0) PRIMARY KEY,
                name TEXT NOT NULL,
                email TEXT NOT NULL,
                region_id NUMBER(38,0) REFERENCES regions(id)
            )
        """)
        cur.execute("""
            CREATE TABLE products (
                id NUMBER(38,0) PRIMARY KEY,
                name TEXT NOT NULL,
                category TEXT NOT NULL,
                price NUMBER(10,2) NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE orders (
                id NUMBER(38,0) PRIMARY KEY,
                customer_id NUMBER(38,0) REFERENCES customers(id),
                product_id NUMBER(38,0) REFERENCES products(id),
                quantity NUMBER(38,0) NOT NULL,
                status TEXT NOT NULL,
                created_at TIMESTAMP_NTZ NOT NULL
            )
        """)
        cur.execute("COMMENT ON TABLE orders IS 'All orders'")
        cur.execute("COMMENT ON COLUMN orders.quantity IS 'Units ordered'")
        cur.executemany(
            "INSERT INTO regions VALUES (%s, %s)",
            [(1, "US"), (2, "EU"), (3, "APAC")],
        )
        cur.executemany(
            "INSERT INTO customers VALUES (%s, %s, %s, %s)",
            [
                (1, "Acme", "acme@example.com", 1),
                (2, "Globex", "globex@example.com", 2),
                (3, "Initech", "initech@example.com", 1),
            ],
        )
        cur.executemany(
            "INSERT INTO products VALUES (%s, %s, %s, %s)",
            [
                (1, "Widget", "tools", 9.99),
                (2, "Gadget", "tools", 19.99),
                (3, "Doohickey", "novelty", 4.99),
            ],
        )
        cur.executemany(
            "INSERT INTO orders VALUES (%s, %s, %s, %s, %s, %s)",
            [
                (1, 1, 1, 2, "completed", "2024-01-15 10:00:00"),
                (2, 1, 2, 1, "completed", "2024-01-20 11:00:00"),
                (3, 2, 3, 5, "pending", "2024-02-10 09:00:00"),
                (4, 2, 1, 3, "completed", "2024-02-15 14:00:00"),
                (5, 3, 2, 1, "cancelled", "2024-03-01 08:00:00"),
                (6, 3, 3, 4, "pending", "2024-03-10 16:00:00"),
            ],
        )
        conn.commit()
        yield schema_name
    finally:
        # Best-effort teardown. cur and schema_name are bound at top of try.
        if schema_created:
            try:
                cur.execute(f"DROP SCHEMA IF EXISTS {schema_name} CASCADE")
            except Exception:
                # Don't mask the original error if setup failed mid-way.
                pass
        try:
            cur.close()
        except Exception:
            pass
        conn.close()


@pytest.fixture
def sf_datasource(sf_transient_schema: str) -> DatasourceConfig:
    """A DatasourceConfig pointing at the transient schema, via
    ``connection_name``. The ``USE SCHEMA`` event listener pins each
    SA connection to the per-session transient schema."""
    return DatasourceConfig(
        name="sf_test",
        type="snowflake",
        connection_name=_CONNECTION_NAME,
        schema_name=sf_transient_schema,
    )


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    sql_client = client.SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=sql_client, **kwargs)
    finally:
        await sql_client.aclose()
        sql_client.close()


def _ingest_idempotent(*, datasource: DatasourceConfig, storage: YAMLStorage,
                       **scope: Any) -> IdempotentIngestResult:
    engine = SlayerQueryEngine(storage=storage)
    try:
        return engine.run_sync(ingest_datasource_idempotent(datasource=datasource, storage=storage,
                                                            client=engine.client_for(datasource), **scope))
    finally:
        engine.close()


@pytest.fixture
def sf_engine(sf_datasource: DatasourceConfig, sf_transient_schema):
    """An ``sa.Engine`` for the transient schema.

    Per the M8 plan addition, ``engine_factory.get_engine`` itself registers
    a ``connect`` event listener that applies USE WAREHOUSE / USE ROLE /
    USE DATABASE / USE SCHEMA when those fields are set on the
    DatasourceConfig. So the fixture only needs to call the factory —
    schema/warehouse/role overrides are wired in production code, not in
    the test harness. (This is what makes ``SlayerQueryEngine`` execution
    paths land in the right session state too.)
    """
    yield engine_factory.get_engine(sf_datasource)


@pytest.fixture
def sf_storage_with_datasets(sf_datasource: DatasourceConfig, tmp_path):
    """YAMLStorage with the four standard datasets pre-saved.
    Caller adds relationships where needed."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))

    orders = SlayerDataset(
        name="orders",
        source="orders",
        data_source="sf_test",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="product_id", expression="product_id", datatype=DataType.INTEGER),
            DatasetField(name="quantity", expression="quantity", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
            DatasetRelationship(to="products", from_columns=["product_id"], to_columns=["id"]),
        ],
    )
    customers = SlayerDataset(
        name="customers",
        source="customers",
        data_source="sf_test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="email", expression="email", datatype=DataType.STRING),
            DatasetField(name="region_id", expression="region_id", datatype=DataType.INTEGER),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"]),
        ],
    )
    products = SlayerDataset(
        name="products",
        source="products",
        data_source="sf_test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
            DatasetField(name="category", expression="category", datatype=DataType.STRING),
            DatasetField(name="price", expression="price", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    regions = SlayerDataset(
        name="regions",
        source="regions",
        data_source="sf_test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="name", expression="name", datatype=DataType.STRING),
        ], primary_key=['id'],
    )
    for m in (orders, customers, products, regions):
        run_sync(storage.save_dataset(m))
    yield storage


# ---------------------------------------------------------------------------
# Smoke tests
# ---------------------------------------------------------------------------


def test_basic_query(sf_storage_with_datasets) -> None:
    """SELECT sum(quantity) FROM orders — minimum smoke for the engine path."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="sum(orders.quantity)")],
    )))
    rows = result.data
    assert len(rows) == 1
    # 6 orders, quantities 2+1+5+3+1+4 = 16
    val = next(iter(rows[0].values()))
    assert int(val) == 16


def test_try_cast_integer_targets(sf_storage_with_datasets) -> None:
    run_sync(check_try_cast_targets(SlayerQueryEngine(storage=sf_storage_with_datasets), dataset="orders"))


def test_author_casts(sf_storage_with_datasets) -> None:
    run_sync(check_author_casts(SlayerQueryEngine(storage=sf_storage_with_datasets), dataset="orders"))


def test_functional_aggregation(sf_storage_with_datasets) -> None:
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    func = run_sync(engine.execute(SlayerQuery(
        population="orders",
        metrics=[QueryMetric(metric="sum(orders.quantity)")],
    )))
    assert int(next(iter(func.data[0].values()))) == 16


def test_query_with_dimension(sf_storage_with_datasets) -> None:
    """Group-by status; assert 3 status groups."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
        metrics=[QueryMetric(metric="count(orders.*)")],
    )))
    rows = result.data
    statuses = {row.get("orders.status") for row in rows}
    assert statuses == {"completed", "pending", "cancelled"}


def test_dev1933_regex_literal_model_column(sf_storage_with_datasets: StorageBackend) -> None:
    """A dataset field holding a ``(?:...)`` regex literal and a ``%``
    LIKE pattern executes verbatim; text() misread ``:too`` as a bind parameter."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    orders = run_sync(sf_storage_with_datasets.get_dataset("orders"))
    assert orders is not None
    run_sync(sf_storage_with_datasets.save_dataset(orders.model_copy(update={"name": "orders_rx", "fields": [
        *orders.fields,
        DatasetField(name="rx", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SNOWFLAKE", expression="CASE WHEN status LIKE '%pend%' OR status = '(?i)(?:too complicated|too complex)' THEN 1 ELSE 0 END")]),
               datatype=DataType.FLOAT),
    ]})))
    result = run_sync(engine.execute(SlayerQuery(
        population="orders_rx",
        dimensions=[QueryDimension(field="orders_rx.rx")],
        metrics=[QueryMetric(metric="count(orders_rx.*)")],
    )))
    by_rx = {int(r["orders_rx.rx"]): r["orders_rx._count"] for r in result.data}
    assert by_rx == {1: 2, 0: 4}


def test_rollup_join_via_explicit_joins(sf_storage_with_datasets) -> None:
    """Cross-dataset metric: orders.customers.regions.name (multi-hop relationship path).

    Seed data: customers 1+3 live in US, customer 2 lives in EU, region 3
    (APAC) has no customers — and the LEFT JOIN chain starts at orders, so
    APAC never surfaces. Exercising orders → customers → regions correctly
    yields exactly {US, EU}."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="customers.regions.name")],
        metrics=[QueryMetric(metric="sum(orders.quantity)")],
    )))
    rows = result.data
    region_names = {row.get("customers.regions.name") for row in rows}
    assert region_names == {"US", "EU"}


# ---------------------------------------------------------------------------
# Aggregation matrix
# ---------------------------------------------------------------------------


def test_median_percentile_native(sf_storage_with_datasets) -> None:
    """Snowflake has native MEDIAN and PERCENTILE_CONT WITHIN GROUP."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="median(orders.quantity)"),
            QueryMetric(metric="percentile(orders.quantity, p=0.5)"),
        ],
    )))
    rows = result.data
    assert len(rows) == 1
    vals = list(rows[0].values())
    # Both should produce a numeric median for the quantities [2,1,5,3,1,4] → 2.5
    for v in vals:
        assert v is not None
        assert float(v) == pytest.approx(2.5, abs=0.01)


def test_stddev_var_native(sf_storage_with_datasets) -> None:
    """Snowflake has native STDDEV_SAMP / VAR_SAMP."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="stddev_samp(orders.quantity)"),
            QueryMetric(metric="var_samp(orders.quantity)"),
        ],
    )))
    rows = result.data
    assert len(rows) == 1
    for v in rows[0].values():
        assert v is not None
        assert float(v) > 0


def test_corr_covar_native(sf_storage_with_datasets) -> None:
    """Snowflake has native CORR / COVAR_SAMP / COVAR_POP."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        metrics=[
            QueryMetric(metric="corr(orders.quantity, other=orders.customer_id)"),
            QueryMetric(metric="covar_samp(orders.quantity, other=orders.customer_id)"),
        ],
    )))
    rows = result.data
    assert len(rows) == 1
    # Both should produce a numeric result (not NaN, not NULL).
    for v in rows[0].values():
        assert v is not None


def test_date_trunc_quarter(sf_storage_with_datasets) -> None:
    """Snowflake native DATE_TRUNC('QUARTER', ts) via sqlglot."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.QUARTER,
        )],
        metrics=[QueryMetric(metric="sum(orders.quantity)")],
    )))
    rows = result.data
    # All orders are in Q1 2024 → exactly one row.
    assert len(rows) == 1


def test_time_shift_dateadd(sf_storage_with_datasets) -> None:
    """time_shift uses INTERVAL → sqlglot transpiles to DATEADD on Snowflake."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        time_dimensions=[TimeDimension(
            field="orders.created_at",
            granularity=TimeGranularity.MONTH,
        )],
        metrics=[
            QueryMetric(metric="sum(orders.quantity)"),
            QueryMetric(metric="time_shift(sum(orders.quantity), -1, 'month')", alias="prev_month"),
        ],
    )))
    rows = result.data
    assert len(rows) >= 1  # Three months in the dataset


def test_rank_transforms(sf_storage_with_datasets) -> None:
    """RANK / DENSE_RANK / PERCENT_RANK / NTILE — standard SQL, no Snowflake
    branch needed."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
        metrics=[
            QueryMetric(metric="sum(orders.quantity)"),
            QueryMetric(metric="rank(sum(orders.quantity), direction='desc')", alias="qty_rank"),
            QueryMetric(metric="dense_rank(sum(orders.quantity), direction='desc')", alias="qty_dense_rank"),
            QueryMetric(metric="ntile(sum(orders.quantity), n=2)", alias="qty_bucket"),
        ],
    )))
    rows = result.data
    # Three status groups → three rows with rank values 1..3
    ranks = {int(row.get("qty_rank")) for row in rows}
    assert ranks == {1, 2, 3}


# ---------------------------------------------------------------------------
# Connection-name path (creator=) vs inline path
# ---------------------------------------------------------------------------


def test_connection_name_path_executes_query(sf_engine, sf_transient_schema) -> None:
    """End-to-end via the ``creator=`` engine bridge: build engine via
    DatasourceConfig.connection_name → execute a SELECT → expect a row."""
    with sf_engine.connect() as conn:
        result = conn.execute(sa.text("SELECT COUNT(*) FROM orders"))
        row = result.fetchone()
        assert row[0] == 6


def test_inline_credentials_path_executes_query(sf_transient_schema) -> None:
    """Read profile fields directly from the TOML, build an inline-form
    DatasourceConfig (no connection_name), open an engine through the
    factory, and execute. Pins the snowflake-sqlalchemy URL form."""
    profile = _profile_or_skip()
    if "password" not in profile:
        pytest.skip("Inline path requires a password in the TOML profile")

    ds = DatasourceConfig(
        name="sf_inline",
        type="snowflake",
        host=profile["account"],
        username=profile["user"],
        password=profile["password"],
        database=profile.get("database"),
        schema_name=sf_transient_schema,
        warehouse=profile.get("warehouse"),
        role=profile.get("role"),
    )
    engine = engine_factory.get_engine(ds)
    with engine.connect() as conn:
        # Inline path may not set the schema if profile lacks one; explicitly USE it.
        conn.execute(sa.text(f"USE SCHEMA {sf_transient_schema}"))
        result = conn.execute(sa.text("SELECT COUNT(*) FROM orders"))
        row = result.fetchone()
        assert row[0] == 6


# ---------------------------------------------------------------------------
# Statement timeout
# ---------------------------------------------------------------------------


def test_statement_timeout_aborts_long_query(sf_engine) -> None:
    """With ``timeout_seconds=1`` and an explicit ``CALL
    SYSTEM$WAIT(5, 'SECONDS')``, Snowflake should raise a
    statement-cancellation error (SQLSTATE 57014 in Snowflake's mapping,
    surfaced as ProgrammingError with errno 604 / 'SQL execution canceled'
    or 'Statement reached its statement or warehouse timeout').

    Assert on the specific error code/message — a bare "any DBAPI error"
    would silently pass for unrelated failures (permission denied, syntax
    error, etc.). If Snowflake doesn't honor STATEMENT_TIMEOUT for the
    chosen wait function on this account/version, fail loudly so we can
    pick a different probe rather than masking a real timeout regression.

    Uses 5 seconds (not 10) to bound suite latency.
    """
    with pytest.raises((sf_errors.ProgrammingError, sa.exc.DBAPIError)) as exc_info:
        client._execute_sql_sync(
            sql="CALL SYSTEM$WAIT(5, 'SECONDS')",
            db_type="snowflake",
            timeout_seconds=1,
            engine=sf_engine,
        )
    msg = str(exc_info.value).lower()
    # Snowflake timeout error vocabulary — match any of the standard markers.
    expected_signals = (
        "statement reached its statement or warehouse timeout",
        "sql execution canceled",
        "statement_timeout_in_seconds",
        "query was canceled",  # alternate phrasing on some account versions
    )
    assert any(sig in msg for sig in expected_signals), (
        f"Snowflake timeout error did not match expected signals.\n"
        f"Expected one of: {expected_signals}\nGot: {msg}"
    )


# ---------------------------------------------------------------------------
# Column-type round-trip
# ---------------------------------------------------------------------------


def test_column_types_round_trip(sf_engine) -> None:
    """A SELECT against each Snowflake type code must round-trip through
    the type-probe door and produce the expected SLayer types."""
    sql = """
        SELECT
            CAST(1 AS NUMBER) AS as_number,
            CAST(1.5 AS DOUBLE) AS as_double,
            CAST('foo' AS VARCHAR) AS as_text,
            CAST(TRUE AS BOOLEAN) AS as_bool,
            CAST('2024-01-01' AS DATE) AS as_date,
            CAST('2024-01-01 10:00' AS TIMESTAMP_NTZ) AS as_ts
    """
    types = client.get_result_column_types_sync(
        client.render_type_probe(sqlglot.parse_one(sql, dialect="snowflake"), dialect=SnowflakeDialect()),
        db_type="snowflake",
        engine=sf_engine,
    )
    assert types["as_number"] == ResultColumnType(type=DataType.INTEGER, db_type="NUMBER(38,0)")
    assert types["as_double"].type == DataType.FLOAT
    assert types["as_text"].type == DataType.STRING
    assert types["as_bool"].type == DataType.BOOLEAN
    assert types["as_date"].type == DataType.DATE
    assert types["as_ts"].type == DataType.DATETIME


def test_session_overrides_apply_to_metadata_reads(sf_transient_schema) -> None:
    profile = _profile_or_skip()
    if not all(profile.get(k) for k in ("role", "warehouse", "database")):
        pytest.skip("profile lacks role / warehouse / database to override")
    ds = DatasourceConfig(
        name="sf_overrides", type="snowflake", connection_name=_CONNECTION_NAME,
        role=profile["role"], warehouse=profile["warehouse"], database=profile["database"],
        schema_name=sf_transient_schema,
    )
    states: dict[int, tuple] = {}

    def _record(dbapi_conn, _conn_record, _proxy) -> None:  # noqa: ANN001
        cur = dbapi_conn.cursor()
        try:
            cur.execute("SELECT CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_DATABASE(), CURRENT_SCHEMA()")
            states[id(dbapi_conn)] = tuple(cur.fetchone())
        finally:
            cur.close()

    sa_engine = engine_factory.get_engine(ds)
    event.listen(sa_engine, "checkout", _record)
    sql_client = client.SlayerSQLClient(datasource=ds)
    locations = [TableLocation(name=n) for n in ("orders", "customers", "products", "regions")]

    async def _reads() -> None:
        await asyncio.gather(
            sql_client.list_objects(None),
            *(sql_client.reflect_columns(loc) for loc in locations),
            *(sql_client.reflect_table_keys(loc) for loc in locations),
        )

    try:
        # A held connection forces the client's reads onto further pooled connections.
        with sa_engine.connect():
            run_sync(_reads())
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)
    expected = tuple(v.upper() for v in (profile["role"], profile["warehouse"], profile["database"], sf_transient_schema))
    assert len(states) >= 2
    assert set(states.values()) == {expected}


# ---------------------------------------------------------------------------
# Auto-ingestion + FK discovery
# ---------------------------------------------------------------------------


def test_auto_ingest_discovers_joins(sf_datasource, sf_transient_schema) -> None:
    """Snowflake stores FK constraints declaratively and exposes them via
    Inspector. Auto-ingestion should pick them up and produce datasets with
    ``relationships:`` entries. Pins the corrected behavior post-spec v2: Snowflake
    is NOT in the no-FK list.

    Coverage:
      - orders → customers (FK on customer_id)
      - orders → products (FK on product_id)
      - customers → regions (second-hop FK on region_id)
      - source/target column names on each relationship
    """
    schema_to_introspect = sf_transient_schema
    models = run_sync(_ingest(sf_datasource, schema=schema_to_introspect))
    by_name = {m.name.lower(): m for m in models}
    orders = by_name.get("orders")
    customers = by_name.get("customers")
    assert orders is not None, f"orders dataset not ingested. Got: {list(by_name)}"
    assert customers is not None, f"customers dataset not ingested. Got: {list(by_name)}"

    # orders → customers / products. DatasetRelationship stores column_pairs as
    # [[source_col, target_col], ...]; flatten the first pair for the
    # standard single-column FK case.
    def _first_pair(j: DatasetRelationship) -> tuple[str, str]:
        pair = j.column_pairs[0]
        return (pair[0].lower(), pair[1].lower())

    orders_joins = {
        j.to.lower(): _first_pair(j)
        for j in (orders.relationships or [])
    }
    assert "customers" in orders_joins, f"orders→customers FK not discovered: {orders_joins}"
    assert "products" in orders_joins, f"orders→products FK not discovered: {orders_joins}"
    # Source/target columns are lowercase regardless of Snowflake's
    # uppercase storage (snowflake-sqlalchemy Inspector returns lowercase).
    assert orders_joins["customers"] == ("customer_id", "id")
    assert orders_joins["products"] == ("product_id", "id")

    # customers → regions (the second hop required for the
    # ``orders.customers.regions.name`` multi-hop path in the query tests).
    customers_joins = {
        j.to.lower(): _first_pair(j)
        for j in (customers.relationships or [])
    }
    assert "regions" in customers_joins, f"customers→regions FK not discovered: {customers_joins}"
    assert customers_joins["regions"] == ("region_id", "id")


def test_a_declared_primary_key_is_not_enforced(sf_datasource, sf_transient_schema) -> None:
    """Spec: models/fk-ingestion › A Snowflake primary key is not enforced."""
    models = run_sync(_ingest(sf_datasource, schema=sf_transient_schema))
    customers = next(m for m in models if m.name.lower() == "customers")
    assert [f.name.lower() for f in customers.fields if f.name in customers.primary_key] == ["id"]
    assert getattr(customers, "enforced_keys") == []


def test_an_authors_trusted_flag_survives_drift(sf_datasource, sf_transient_schema, tmp_path) -> None:
    """Spec: models/schema-drift › An author's trusted flag is never cleared."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    result = _ingest_idempotent(datasource=sf_datasource, storage=storage, schema=sf_transient_schema)
    assert not result.errors, result.errors
    engine = SlayerQueryEngine(storage=storage)
    try:
        orders = engine.run_sync(storage.get_dataset("orders", data_source=sf_datasource.name))
        assert orders is not None
        data = orders.model_dump()
        for rel in data["relationships"]:
            rel["trusted"] = True
        engine.run_sync(storage.save_dataset(SlayerDataset.model_validate(data)))
        entries = engine.run_sync(engine.validate_datasets(data_source=sf_datasource.name))
        assert not [e for e in entries if e.dataset_name == "orders"], entries
        engine.run_sync(engine.apply_drift_deletes(entries))
        reloaded = engine.run_sync(storage.get_dataset("orders", data_source=sf_datasource.name))
    finally:
        engine.close()
    assert reloaded is not None
    assert [getattr(r, "trusted") for r in reloaded.relationships] == [True] * len(reloaded.relationships)


def test_auto_ingest_imports_comments(sf_datasource, sf_transient_schema) -> None:
    """Snowflake table/column comments must land on dataset/field descriptions."""
    models = run_sync(_ingest(sf_datasource, schema=sf_transient_schema))
    by_name = {m.name.lower(): m for m in models}
    orders = by_name["orders"]
    assert orders.description == "All orders"
    cols = {c.name.lower(): c for c in orders.fields}
    assert cols["quantity"].description == "Units ordered"
    assert cols["status"].description is None
    assert by_name["regions"].description is None


# ---------------------------------------------------------------------------
# EXPLAIN
# ---------------------------------------------------------------------------


def test_explain_query_uses_explain_using_json(sf_storage_with_datasets) -> None:
    """``engine.execute(..., explain=True)`` should call ``EXPLAIN USING JSON``
    on Snowflake (the prefix from _explain_prefix_map). Asserts the call
    succeeds and returns a non-empty plan."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(
        query=SlayerQuery(
            population="orders",
            metrics=[QueryMetric(metric="sum(orders.quantity)")],
        ),
        explain=True,
    ))
    rows = result.data
    # Snowflake EXPLAIN USING JSON returns a single row with a JSON plan.
    assert len(rows) >= 1


# ---------------------------------------------------------------------------
# Identifier casing
# ---------------------------------------------------------------------------


def test_lowercase_identifier_resolves_to_uppercase_storage(sf_engine) -> None:
    """Snowflake stores unquoted ``orders`` as ``ORDERS`` but resolves
    unquoted references case-insensitively. sqlglot emits lowercase
    unquoted identifiers for the snowflake dialect, which therefore
    resolves correctly."""
    with sf_engine.connect() as conn:
        result = conn.execute(sa.text("SELECT COUNT(*) FROM orders"))
        assert result.fetchone()[0] == 6


def test_uppercase_identifier_also_resolves(sf_engine) -> None:
    """Uppercase unquoted ``ORDERS`` must resolve identically — Snowflake's
    storage case is uppercase but the resolution is case-insensitive for
    unquoted refs."""
    with sf_engine.connect() as conn:
        result = conn.execute(sa.text("SELECT COUNT(*) FROM ORDERS"))
        assert result.fetchone()[0] == 6


def test_quoted_uppercase_identifier_resolves(sf_engine) -> None:
    '''``"ORDERS"`` (quoted, uppercase) resolves directly against the
    uppercased storage and works. Useful gotcha for users who manually
    quote identifiers.'''
    with sf_engine.connect() as conn:
        result = conn.execute(sa.text('SELECT COUNT(*) FROM "ORDERS"'))
        assert result.fetchone()[0] == 6


def test_quoted_lowercase_identifier_fails(sf_engine) -> None:
    '''``"orders"`` (quoted, lowercase) FAILS — quoted identifiers are
    case-sensitive on Snowflake, and the stored name is uppercase. Pins
    the documented identifier-casing caveat: users writing
    ``"Revenue"`` in DatasetField.sql on Snowflake must match storage exactly.
    '''
    with sf_engine.connect() as conn:
        stmt = sa.text('SELECT COUNT(*) FROM "orders"')
        with pytest.raises((ProgrammingError, sa.exc.DBAPIError)):
            conn.execute(stmt)


def test_inspector_returns_lowercase_column_names(sf_engine, sf_transient_schema) -> None:
    """``snowflake-sqlalchemy`` Inspector lowercases by default. SLayer's
    ingestion relies on this for round-tripping ``DatasetField.name`` with the
    SQL the generator emits. Pass the schema explicitly — the Inspector
    doesn't pick up the per-connection ``USE SCHEMA`` from the listener."""
    inspector = sa.inspect(sf_engine)
    cols = inspector.get_columns("orders", schema=sf_transient_schema)
    names = {c["name"] for c in cols}
    assert "id" in names
    assert "customer_id" in names
    assert "created_at" in names


def test_inspector_returns_lowercase_fk_metadata(sf_engine, sf_transient_schema) -> None:
    """FK introspection casing — referred_table and referred_columns are
    lowercase, matching get_table_names / get_columns output, so the FK
    resolution in ingestion produces datasets whose relationship targets match
    other datasets' names by string equality."""
    inspector = sa.inspect(sf_engine)
    fks = inspector.get_foreign_keys("orders", schema=sf_transient_schema)
    by_referred = {fk["referred_table"]: fk for fk in fks}
    assert "customers" in by_referred, f"FK to customers missing: {by_referred}"
    assert "products" in by_referred, f"FK to products missing: {by_referred}"
    assert by_referred["customers"]["constrained_columns"] == ["customer_id"]
    assert by_referred["customers"]["referred_columns"] == ["id"]


def test_query_result_keys_use_lowercase(sf_storage_with_datasets) -> None:
    """Result-column keys returned by SlayerQueryEngine use the dataset's
    lowercase field names (not Snowflake's uppercase storage form).
    Pins the user-facing API: `result.rows[0]["orders.status"]` works,
    `result.rows[0]["ORDERS.STATUS"]` would silently miss."""
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    result = run_sync(engine.execute(SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
        metrics=[QueryMetric(metric="count(orders.*)")],
    )))
    rows = result.data
    assert rows
    first_row = rows[0]
    keys = set(first_row.keys())
    # Lowercase form is the canonical key.
    assert "orders.status" in keys, f"Expected lowercase 'orders.status' in row keys, got: {keys}"


# ---------------------------------------------------------------------------
# Mixed-case identifiers must be double-quoted for Snowflake.
#
# Snowflake folds UNQUOTED identifiers to UPPERCASE. A column created via
# QUOTED DDL (``"StateFlag"``) is stored with genuinely mixed case, so an
# UNQUOTED reference (which folds to ``STATEFLAG``) fails to resolve — exactly
# the upper-folding mirror of the Postgres bug. The fix quotes it, so the
# dataset (which writes ``StateFlag`` unquoted, as an OTF agent would) executes.
# ---------------------------------------------------------------------------

@pytest.fixture
def sf_dev1645_storage(sf_transient_schema: str, sf_datasource: DatasourceConfig, tmp_path):
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        # QUOTED mixed-case column => genuinely stored as "StateFlag".
        cur.execute('CREATE TABLE dev1645_accounts (id INT, "StateFlag" TEXT)')
        cur.executemany(
            'INSERT INTO dev1645_accounts (id, "StateFlag") VALUES (%s, %s)',
            [(1, "Dormant"), (2, "Active"), (3, "Dormant")],
        )
        conn.commit()

        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(sf_datasource))
        model = SlayerDataset(
            name="dev1645_accounts",
            source="dev1645_accounts",
            data_source="sf_test",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                # Written UNQUOTED — the fix must emit "StateFlag".
                DatasetField(name="is_inactive", datatype=DataType.BOOLEAN,
                       expression="CASE WHEN StateFlag = 'Dormant' THEN TRUE ELSE FALSE END"),
            ], primary_key=['id'],
        )
        run_sync(storage.save_dataset(model))
        yield storage
    finally:
        try:
            cur.execute("DROP TABLE IF EXISTS dev1645_accounts")
            conn.commit()
        finally:
            cur.close()
            conn.close()


def test_dev1645_mixed_case_column_executes(sf_dev1645_storage) -> None:
    """Filter on a derived field referencing UNQUOTED mixed-case StateFlag —
    must execute on Snowflake (upper-folding), proving universal quoting is
    correct there too."""
    engine = SlayerQueryEngine(storage=sf_dev1645_storage)
    result = run_sync(engine.execute(SlayerQuery(
        population="dev1645_accounts",
        metrics=[QueryMetric(metric="count(dev1645_accounts.*)", alias="cnt")],
        filters=["dev1645_accounts.is_inactive == True"],
    )))
    assert result.data[0]["cnt"] == 2


def test_every_snowflake_alias_failure_is_quoted(sf_engine) -> None:
    assert unquoted_alias_failures(
        dialect="snowflake", words=keyword_universe(SNOWFLAKE_KEYWORDS), table="regions", column="id",
        fails=sa_statement_fails(sf_engine), workers=cast(QueuePool, sf_engine.pool).size(),
    ) == []


# ---------------------------------------------------------------------------
# Portable Mode-B library (spec: queries/scalar-functions, regex, json, mixed-type-coercion, string-matching)
# ---------------------------------------------------------------------------


@pytest.fixture
def sf_dev2120_storage(sf_transient_schema: str, sf_datasource: DatasourceConfig, tmp_path):
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in dev2120_table_statements(LIB, dialect="snowflake"):
            cur.execute(stmt)
        cur.execute("CREATE TABLE docs (id NUMBER(38,0), payload VARIANT)")
        rows = ", ".join(f"({rid}, {server_literal(doc, kind='TEXT', dialect='snowflake')})" for rid, doc in DOCS_ROWS)
        cur.execute(f"INSERT INTO docs SELECT column1, PARSE_JSON(column2) FROM VALUES {rows}")
        conn.commit()
        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(sf_datasource))
        base = lib_dataset(data_source="sf_test")
        run_sync(storage.save_dataset(base.model_copy(update={
            "fields": [c.model_copy(update={"expression": c.name}) for c in base.fields]})))
        for model in run_sync(_ingest(sf_datasource, include_tables=["docs"])):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        try:
            cur.execute("DROP TABLE IF EXISTS lib")
            cur.execute("DROP TABLE IF EXISTS docs")
            conn.commit()
        finally:
            cur.close()
            conn.close()


def test_dev2120_library(sf_dev2120_storage) -> None:
    run_sync(check_library(SlayerQueryEngine(storage=sf_dev2120_storage)))


def test_dev2120_variant_column(sf_dev2120_storage) -> None:
    run_sync(check_native_json(SlayerQueryEngine(storage=sf_dev2120_storage)))


# ---------------------------------------------------------------------------
# One logical bucket type; a DATE meeting a TIMESTAMP reads as midnight
# ---------------------------------------------------------------------------


@pytest.fixture
def sf_logical_types_storage(sf_transient_schema: str, sf_datasource: DatasourceConfig, tmp_path):
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in logical_type_statements("snowflake"):
            cur.execute(stmt)
        conn.commit()
        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(logical_type_granularities(sf_datasource)))
        for model in logical_type_datasets(data_source=sf_datasource.name):
            run_sync(storage.save_dataset(model.model_copy(update={
                "fields": [c.model_copy(update={"expression": c.name}) for c in model.fields]})))
        yield storage
    finally:
        try:
            for table in ("bk", "mx"):
                cur.execute(f"DROP TABLE IF EXISTS {sf_transient_schema}.{table}")
            conn.commit()
        finally:
            cur.close()
            conn.close()


def test_logical_bucket_types(sf_logical_types_storage, sf_datasource: DatasourceConfig) -> None:
    run_sync(check_bucket_matrix(SlayerQueryEngine(storage=sf_logical_types_storage), backend="snowflake",
                                 data_source=sf_datasource.name))


def test_date_meets_timestamp_as_midnight(sf_logical_types_storage, sf_datasource: DatasourceConfig) -> None:
    run_sync(check_mixed(SlayerQueryEngine(storage=sf_logical_types_storage), backend="snowflake",
                         data_source=sf_datasource.name))


def test_logical_types_hold_under_a_zoned_timestamp_mapping(
    sf_logical_types_storage, sf_datasource: DatasourceConfig,
) -> None:
    """A bare ``TIMESTAMP`` would follow the session mapping: every cast SLayer emits stays naive."""
    ds = run_sync(sf_logical_types_storage.get_datasource(sf_datasource.name))
    engine_factory.invalidate_engine(ds)

    def _zoned_session(dbapi_conn, _conn_record) -> None:  # noqa: ANN001
        cur = dbapi_conn.cursor()
        try:
            cur.execute("ALTER SESSION SET TIMESTAMP_TYPE_MAPPING = 'TIMESTAMP_LTZ', TIMEZONE = 'America/Sao_Paulo'")
        finally:
            cur.close()

    event.listen(engine_factory.get_engine(ds), "connect", _zoned_session)
    try:
        engine = SlayerQueryEngine(storage=sf_logical_types_storage)
        run_sync(check_bucket_matrix(engine, backend="snowflake", data_source=sf_datasource.name))
        run_sync(check_mixed(engine, backend="snowflake", data_source=sf_datasource.name))
    finally:
        engine_factory.invalidate_engine(ds)


# ---------------------------------------------------------------------------
# List fields: untyped ARRAY element inference (spec: models/list-columns, queries/list-functions,
# queries/list-children, aggregations/collect)
# ---------------------------------------------------------------------------

_INFERRED = (
    "CREATE TABLE inferred (id NUMBER(38,0), ints ARRAY, mixed ARRAY, objs ARRAY, empty ARRAY)",
    "INSERT INTO inferred SELECT 1, ARRAY_CONSTRUCT(1, 2), ARRAY_CONSTRUCT('a', 1), "
    "ARRAY_CONSTRUCT(OBJECT_CONSTRUCT('k', 1)), ARRAY_CONSTRUCT()",
    "CREATE TABLE structured (id NUMBER(38,0), typed ARRAY(VARCHAR))",
    "INSERT INTO structured SELECT 1, ['go', 'sql']::ARRAY(VARCHAR) UNION ALL SELECT 2, ['sql']::ARRAY(VARCHAR)",
)


@pytest.fixture(scope="module")
def _sf_list_tables(sf_transient_schema: str):
    """The list tables, seeded once per module; tests only read them."""
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in [*contractors_statements(dialect="snowflake"), *assignments_statements(dialect="snowflake"),
                     *mixed_numbers_statements(dialect="snowflake"), *_INFERRED]:
            cur.execute(stmt)
        conn.commit()
        yield cur
    finally:
        try:
            for table in ("contractors", "assignments", "mixed", "inferred", "structured"):
                cur.execute(f"DROP TABLE IF EXISTS {table}")
            conn.commit()
        finally:
            cur.close()
            conn.close()


@pytest.fixture
def sf_lists(_sf_list_tables, sf_datasource: DatasourceConfig, tmp_path):
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    for base in (contractors_dataset(data_source="sf_test"), assignments_dataset(data_source="sf_test")):
        run_sync(storage.save_dataset(base.model_copy(update={
            "fields": [c.model_copy(update={"expression": c.name}) for c in base.fields]})))
    run_sync(storage.save_dataset(mixed_numbers_dataset(data_source="sf_test", explicit_sql=True)))
    return storage, _sf_list_tables


def _elements(datasource: DatasourceConfig, table: str) -> dict[str, tuple[DataType | None, DataType | None]]:
    (model,) = run_sync(_ingest(datasource, include_tables=[table]))
    return {c.name: (c.datatype, c.element_type) for c in model.fields if c.name != "id"}


def test_lists(sf_lists) -> None:
    run_sync(check_lists(SlayerQueryEngine(storage=sf_lists[0]), dialect="snowflake"))


def test_mixed_numeric_lists(sf_lists) -> None:
    run_sync(check_mixed_numbers(SlayerQueryEngine(storage=sf_lists[0])))


@pytest.fixture(scope="module")
def _sf_array_agg_table(sf_transient_schema: str):
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in array_agg_statements(dialect="snowflake", table="array_agg_orders"):
            cur.execute(stmt)
        conn.commit()
        yield
    finally:
        try:
            cur.execute("DROP TABLE IF EXISTS array_agg_orders")
            conn.commit()
        finally:
            cur.close()
            conn.close()


def test_array_agg_same_value(_sf_array_agg_table, sf_datasource: DatasourceConfig, tmp_path) -> None:
    """Spec: Same value on every supporting database; NULL elements and NULL lists decode from Snowflake's JSON."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    run_sync(storage.save_dataset(array_agg_orders(data_source="sf_test", sql_table="array_agg_orders")))
    run_sync(check_array_agg(SlayerQueryEngine(storage=storage)))


def test_array_agg_null_elements_through_list_functions(_sf_array_agg_table, sf_datasource: DatasourceConfig,
                                                         tmp_path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    run_sync(storage.save_dataset(array_agg_orders(data_source="sf_test", sql_table="array_agg_orders")))
    resp = run_sync(SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate(array_agg_body(
        "length(ARRAY_AGG(orders.status))", "contains(ARRAY_AGG(orders.status), 'open')"))))
    assert {r["r"]: (int(r["v0"]), bool(r["v1"])) for r in resp.data} == {"N": (2, True), "S": (1, False)}


def test_untyped_array_elements_inferred(sf_lists, sf_datasource: DatasourceConfig) -> None:
    assert _elements(sf_datasource, "inferred") == {
        "ints": (DataType.ARRAY, DataType.INTEGER), "mixed": (DataType.ARRAY, DataType.STRING),
        "objs": (DataType.ARRAY, DataType.OPAQUE), "empty": (DataType.ARRAY, DataType.OPAQUE)}
    assert _elements(sf_datasource, "contractors")["scores"] == (DataType.ARRAY, DataType.INTEGER)


def test_structured_array_needs_no_inference_query(sf_lists, sf_datasource: DatasourceConfig) -> None:
    statements: list[str] = []

    def record(conn, cursor, statement, *args) -> None:  # noqa: ARG001 — SQLAlchemy listener signature
        statements.append(statement)

    event.listen(sa.engine.Engine, "before_cursor_execute", record)
    try:
        assert _elements(sf_datasource, "structured") == {"typed": (DataType.ARRAY, DataType.STRING)}
    finally:
        event.remove(sa.engine.Engine, "before_cursor_execute", record)
    assert not [s for s in statements if "FLATTEN" in s.upper()], statements


@pytest.mark.parametrize(("filters", "kept"), [
    (["contains(structured.typed, 'go')"], {1}),
    (["contains_any(structured.typed, ['go', 'rust'])"], {1}),
    (["contains_all(structured.typed, ['go', 'sql'])"], {1}),
    (["length(structured.typed) = 1"], {2}),
    (["structured.typed.value = 'sql'"], {1, 2}),
])
def test_list_functions_on_a_structured_array(sf_lists: tuple[YAMLStorage, Any], sf_datasource: DatasourceConfig, filters, kept) -> None:
    storage, _ = sf_lists
    (model,) = run_sync(_ingest(sf_datasource, include_tables=["structured"]))
    run_sync(storage.save_dataset(model))
    resp = run_sync(SlayerQueryEngine(storage=storage).execute(
        {"population": "structured", "dimensions": ["structured.id"], "filter": filters}))
    assert {int(r["structured.id"]) for r in resp.data} == kept, resp.sql


def test_reingest_reinfers_only_unknown_elements(sf_lists: tuple[YAMLStorage, Any], sf_datasource: DatasourceConfig) -> None:
    storage, cur = sf_lists
    cur.execute("CREATE OR REPLACE TABLE reingested CLONE inferred")  # a private copy: the seeded tables stay read-only
    try:
        for model in run_sync(_ingest(sf_datasource, include_tables=["reingested"])):
            run_sync(storage.save_dataset(model))
        cur.execute("INSERT INTO reingested SELECT 2, ARRAY_CONSTRUCT('x'), NULL, NULL, ARRAY_CONSTRUCT(7)")
        _ingest_idempotent(datasource=sf_datasource, storage=storage, include_tables=["reingested"])
        model = run_sync(storage.get_dataset("reingested", data_source="sf_test"))
        assert model is not None
    finally:
        cur.execute("DROP TABLE IF EXISTS reingested")
    typed = {c.name: c.element_type for c in model.fields if c.name in ("ints", "empty")}
    assert typed == {"ints": DataType.INTEGER, "empty": DataType.INTEGER}


# ---------------------------------------------------------------------------
# A warm statement costs one request
# ---------------------------------------------------------------------------


def _session_history(session_id: str) -> list[str]:
    """The statements one Snowflake session sent, in order."""
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT query_text FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY_BY_SESSION("
            "SESSION_ID => %s, RESULT_LIMIT => 1000)) ORDER BY start_time",
            (int(session_id),),
        )
        return [text for (text,) in cur.fetchall()]
    finally:
        conn.close()


def _first_value(rows: list[dict[str, Any]]) -> Any:
    return next(iter(rows[0].values()))


def _overrides_datasource(schema: str) -> DatasourceConfig:
    profile = _profile_or_skip()
    if not all(profile.get(k) for k in ("role", "warehouse", "database")):
        pytest.skip("profile lacks role / warehouse / database to override")
    return DatasourceConfig(
        name="sf_overrides", type="snowflake", connection_name=_CONNECTION_NAME,
        role=profile["role"], warehouse=profile["warehouse"], database=profile["database"], schema_name=schema,
    )


@pytest.mark.parametrize("path", PATHS)
def test_warm_statement_costs_one_request(sf_datasource: DatasourceConfig, path: str) -> None:
    engine_factory.invalidate_engine(sf_datasource)
    try:
        rows = run_three(
            client.SlayerSQLClient(datasource=sf_datasource), path=path,
            sql=lambda marker: f"SELECT CURRENT_SESSION() AS sid, '{marker}' AS m",
        )
    finally:
        engine_factory.invalidate_engine(sf_datasource)
    assert_one_request_each(_session_history(_first_value(rows[0])))


def test_session_overrides_are_set_once_per_connection(sf_transient_schema: str) -> None:
    ds = _overrides_datasource(sf_transient_schema)
    engine_factory.invalidate_engine(ds)
    try:
        rows = run_three(
            client.SlayerSQLClient(datasource=ds), path="sync",
            sql=lambda marker: (
                "SELECT CURRENT_SESSION() AS sid, CURRENT_ROLE() AS r, CURRENT_WAREHOUSE() AS w,"
                f" CURRENT_DATABASE() AS d, CURRENT_SCHEMA() AS s, '{marker}' AS m"
            ),
        )
    finally:
        engine_factory.invalidate_engine(ds)
    states = [tuple(r[0].values()) for r in rows]
    assert {state[0] for state in states} == {states[0][0]}, "statements ran on more than one connection"
    expected = tuple(v.upper() for v in (ds.role, ds.warehouse, ds.database, ds.schema_name))  # type: ignore[union-attr]
    assert [state[1:5] for state in states] == [expected] * 3
    history = _session_history(states[0][0])
    first = next(i for i, text in enumerate(history) if MARKERS[0] in text)
    uses = [text.upper() for text in history if text.lstrip().upper().startswith("USE ")]
    assert [u.split()[1] for u in uses] == ["ROLE", "WAREHOUSE", "DATABASE", "SCHEMA"], history
    assert all(text.upper() not in uses for text in history[first:]), history


def test_use_statement_is_refused(sf_transient_schema: str) -> None:
    ds = _overrides_datasource(sf_transient_schema)
    engine_factory.invalidate_engine(ds)
    sql_client = client.SlayerSQLClient(datasource=ds)
    try:
        session_id = _first_value(sql_client.execute_sync("SELECT CURRENT_SESSION() AS sid").rows)
        with pytest.raises(client.SessionStatementRefused, match="USE"):
            sql_client.execute_sync("USE WAREHOUSE other_wh")
        warehouse = _first_value(sql_client.execute_sync("SELECT CURRENT_WAREHOUSE() AS w").rows)
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)
    assert warehouse == ds.warehouse.upper()  # type: ignore[union-attr]
    assert not any("OTHER_WH" in text.upper() for text in _session_history(session_id))


def test_quoted_lowercase_table_ingests_types_and_queries(sf_datasource, sf_engine, sf_transient_schema,
                                                         tmp_path) -> None:
    '''A quoted lower-case ``"lower_items"`` is not ``LOWER_ITEMS``: ingestion and import typing name it exactly.'''
    with sf_engine.connect() as conn:
        conn.execute(sa.text('CREATE TABLE "lower_items" (qty NUMBER(38,0), "tags" ARRAY)'))
        conn.execute(sa.text('INSERT INTO "lower_items" SELECT 7, ARRAY_CONSTRUCT(1, 2)'))
        conn.commit()
    try:
        live = LiveDatasource(offline_reason=None, data_source="sf_test", db_type="snowflake", dialect="snowflake")
        sql_table = f'{sf_transient_schema}."lower_items"'
        caller = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "caller")),
                                   client_factory=lambda ds: client.SlayerSQLClient(datasource=ds, sa_engine=sf_engine))
        try:
            caller.run_sync(live.collect(client=caller.client_for(sf_datasource),
                                         convert=lambda: live.source(sql_table=sql_table)))
        finally:
            caller.close()
        source = live.source(sql_table=sql_table)
        assert isinstance(source, LiveSource)
        assert source.field("qty") == (DataType.INTEGER, None)
        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(sf_datasource))
        _ingest_idempotent(datasource=sf_datasource, storage=storage, schema=sf_transient_schema,
                           include_tables=["lower_items"])
        model = run_sync(storage.get_dataset("lower_items"))
        assert model is not None
        assert model.source_table() == f'{sf_transient_schema.lower()}."lower_items"'
        tags = model.get_field("tags")
        assert tags is not None
        assert tags.element_type is DataType.INTEGER
        assert tags.definition_sql == '"tags"'
        engine = SlayerQueryEngine(storage=storage)
        try:
            rows = run_sync(engine.execute({"population": "lower_items", "dimensions": ["lower_items.qty"]})).data
        finally:
            engine.close()
        assert [r["lower_items.qty"] for r in rows] == [7]
    finally:
        with sf_engine.connect() as conn:
            conn.execute(sa.text('DROP TABLE IF EXISTS "lower_items"'))
            conn.commit()


def test_a_foreign_key_to_a_quoted_lowercase_table_binds(sf_datasource, sf_engine, sf_transient_schema) -> None:
    '''A foreign key to quoted ``"lower_parent"`` binds to it, not to an unquoted ``LOWER_PARENT``.'''
    with sf_engine.connect() as conn:
        conn.execute(sa.text('CREATE TABLE "lower_parent" (id NUMBER(38,0) PRIMARY KEY)'))
        conn.execute(sa.text('CREATE TABLE lower_child (id NUMBER(38,0) PRIMARY KEY, '
                             'parent_id NUMBER(38,0) REFERENCES "lower_parent"(id))'))
        conn.commit()
    try:
        datasets = run_sync(_ingest(sf_datasource, schema=sf_transient_schema,
                                    include_tables=["lower_parent", "lower_child"]))
        child = next(d for d in datasets if d.name == "lower_child")
        assert [r.to for r in child.relationships] == ["lower_parent"]
    finally:
        with sf_engine.connect() as conn:
            conn.execute(sa.text('DROP TABLE IF EXISTS lower_child'))
            conn.execute(sa.text('DROP TABLE IF EXISTS "lower_parent"'))
            conn.commit()


def test_join_cardinality_profiles_snowflake_keys(sf_storage_with_datasets) -> None:
    '''Profiling reads ``orders``/``customer_id`` as Snowflake folds them (``ORDERS``/``CUSTOMER_ID``).'''
    engine = SlayerQueryEngine(storage=sf_storage_with_datasets)
    try:
        report = run_sync(engine.detect_relationship_cardinality(data_source="sf_test", dataset="orders"))
    finally:
        engine.close()
    (finding,) = [f for f in report.findings if f.to == "customers"]
    assert finding.detected is RelationshipCardinality.MANY_TO_ONE


# --------------------------------------------------------------------------- #
# Spec: aggregations/distinct-and-percentiles — native PERCENTILE_DISC and APPROX_PERCENTILE.
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def _sf_dev2458_tables(sf_transient_schema: str):
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in dev2458.statements(dialect="snowflake"):
            cur.execute(stmt)
        conn.commit()
        yield
    finally:
        try:
            for table in ("pq", "pq_items"):
                cur.execute(f"DROP TABLE IF EXISTS {table}")
            conn.commit()
        finally:
            cur.close()
            conn.close()


@pytest.mark.parametrize("check", [*dev2458.COMMON_CHECKS, dev2458.check_approx_types], ids=lambda c: c.__name__)
def test_distinct_and_percentiles(_sf_dev2458_tables, sf_datasource: DatasourceConfig, tmp_path, check) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    for model in dev2458.datasets(data_source="sf_test", explicit_sql=True):
        run_sync(storage.save_dataset(model))
    run_sync(dev2458.run_check(check, storage=storage))


# --------------------------------------------------------------------------- #
# Spec: queries/window-functions — Snowflake runs or refuses every window shape it rejects.
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def _sf_window_tables(sf_transient_schema: str):
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in dev2530.server_statements("snowflake"):
            cur.execute(stmt)
        conn.commit()
        yield
    finally:
        try:
            for table in ("w_orders", "w_scores", "w_ties"):
                cur.execute(f"DROP TABLE IF EXISTS {table}")
            conn.commit()
        finally:
            cur.close()
            conn.close()


@pytest.fixture
def sf_windows(_sf_window_tables, sf_datasource: DatasourceConfig, tmp_path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    for model in dev2530.server_datasets(data_source=sf_datasource.name):
        run_sync(storage.save_dataset(model.model_copy(update={
            "fields": [c if c.expression else c.model_copy(update={"expression": c.name}) for c in model.fields]})))
    return SlayerQueryEngine(storage=storage)


@pytest.mark.parametrize("case", dev2530.OFFSET_CASES, ids=lambda c: c.case_id)
def test_window_offset_functions(sf_windows: SlayerQueryEngine, case: WindowCase) -> None:
    run_sync(check_window_case(sf_windows, case))


@pytest.mark.parametrize("check", [dev2530.check_snowflake_value_functions, dev2530.check_peer_groups_share_a_value,
                                   dev2530.check_orderless_peers, dev2530.check_snowflake_nth_value_refusal,
                                   dev2530.check_measure_nth_value_over_ties],
                         ids=lambda c: c.__name__)
def test_window_frames(sf_windows: SlayerQueryEngine, check) -> None:
    run_sync(check(sf_windows))


# --------------------------------------------------------------------------- #
# Spec: compatibility/sqlglot-releases — a sub-day or week difference divides whole units.
# --------------------------------------------------------------------------- #
_DIFF_CASES = [c for c in matrix_cases() if c.case_id.split("|") in (
    ["diff", "hour", "t1-t2"], ["diff", "minute", "t1-t2"], ["diff", "week", "t1-t2"], ["diff", "week_sunday", "t1-t2"])]


@pytest.fixture(scope="module")
def _sf_diff_table(sf_transient_schema: str):
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in server_table_statements(DT.model_copy(update={"name": "diff_dt"}), backend="snowflake"):
            cur.execute(stmt)
        conn.commit()
        yield
    finally:
        try:
            cur.execute("DROP TABLE IF EXISTS diff_dt")
            conn.commit()
        finally:
            cur.close()
            conn.close()


@pytest.mark.parametrize("case", _DIFF_CASES, ids=[c.case_id for c in _DIFF_CASES])
def test_a_difference_counts_whole_units(_sf_diff_table, sf_datasource: DatasourceConfig, tmp_path,
                                         case: DateCase) -> None:
    """The whole units between the truncated operands, negative spans included."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    model = dt_dataset(data_source=sf_datasource.name)
    run_sync(storage.save_dataset(model.model_copy(update={
        "source": "diff_dt", "fields": [c.model_copy(update={"expression": c.name}) for c in model.fields]})))
    assert_case(run_sync(SlayerQueryEngine(storage=storage).execute(matrix_query(case))).data, case)


# ---------------------------------------------------------------------------
# A schema whose name holds a dot (spec: database/client-contract, models/table-names)
# ---------------------------------------------------------------------------

_SUFFIX = uuid.uuid4().hex[:8]
#: Unique on the shared account; prefixed tables never collide with another schema's under ``--all-schemas``.
_DOTTED_SEED = Seed(schema_name=f"sales.v1_{_SUFFIX}", prefix=f"d{_SUFFIX}_")


def _dotted_ddl(seed: Seed) -> list[str]:
    q, p = seed.quoted, seed.prefix
    return [
        f"CREATE TRANSIENT SCHEMA {q}",
        f"CREATE TABLE {q}.{p}customers (id NUMBER(38,0) PRIMARY KEY, name TEXT)",
        f"CREATE TABLE {q}.{p}orders (id NUMBER(38,0) PRIMARY KEY, "
        f"customer_id NUMBER(38,0) REFERENCES {q}.{p}customers(id), code TEXT UNIQUE, amount NUMBER(38,0))",
        f"INSERT INTO {q}.{p}customers VALUES (1, 'a'), (2, 'b')",
        f"INSERT INTO {q}.{p}orders VALUES (1, 1, 'x', 10), (2, 2, 'y', 20)",
        f"COMMENT ON TABLE {q}.{p}orders IS '{TABLE_COMMENT}'",
        f"CREATE VIEW {q}.{p}orders_v AS SELECT * FROM {q}.{p}orders",
    ]


@pytest.fixture(scope="module")
def dotted_ds(sf_transient_schema: str):
    profile = _profile_or_skip()
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        if profile.get("database"):
            cur.execute(f"USE DATABASE {profile['database']}")
        for statement in _dotted_ddl(_DOTTED_SEED):
            cur.execute(statement)
        yield DatasourceConfig(name="sf_test", type="snowflake", connection_name=_CONNECTION_NAME,
                               schema_name=sf_transient_schema)
    finally:
        try:
            cur.execute(f"DROP SCHEMA IF EXISTS {_DOTTED_SEED.quoted} CASCADE")
        finally:
            cur.close()
            conn.close()


class TestSnowflakeDottedSchema(DottedSchemaChecks):
    seed = _DOTTED_SEED

    async def test_all_schemas_ingests_it(self, dotted_ds: DatasourceConfig, tmp_path) -> None:
        """Spec: models/table-names › Every Tier-1 database that allows a dotted schema. Through the ingestion API,
        not the CLI's exit code: other schemas on the shared account collide by name, which the scenario ignores."""
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(dotted_ds)
        async with sql_client(dotted_ds) as client:
            await ingest_datasource_idempotent(datasource=dotted_ds, storage=storage, client=client, all_schemas=True)
        dataset = await dotted_orders(storage, ds=dotted_ds, seed=_DOTTED_SEED)
        await check_answers_without_drift(storage, ds=dotted_ds, dataset=dataset)

    async def test_a_dotted_default_schema(self, dotted_ds: DatasourceConfig, tmp_path) -> None:
        """Spec: models/table-names › A dotted default schema on Snowflake."""
        ds = DatasourceConfig.model_validate({**dotted_ds.model_dump(), "schema_name": _DOTTED_SEED.quoted})
        async with sql_client(ds) as sql:
            assert str(await sql.default_schema()) == _DOTTED_SEED.schema_name
        orders = _DOTTED_SEED.orders
        bare = SlayerDataset(name="orders", source=orders, data_source=ds.name,
                             fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)])
        storage = YAMLStorage(base_dir=str(tmp_path))
        async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
            await storage.save_dataset(bare)
            response = await engine.execute(SlayerQuery.model_validate(
                {"population": "orders", "metrics": [{"metric": "count(orders.*)", "alias": "n"}]}))
        assert [next(iter(row.values())) for row in response.data] == [ORDER_ROWS], response.data


async def test_all_schemas_leaves_out_information_schema(sf_datasource: DatasourceConfig,
                                                         sf_transient_schema: str) -> None:
    """Spec: models/ingest-scope › Snowflake's INFORMATION_SCHEMA is never in an ``all_schemas`` scope."""
    sql_client = client.SlayerSQLClient(datasource=sf_datasource)
    try:
        scope = await resolve_ingest_scope(client=sql_client, requested=None, all_schemas=True,
                                           datasource_schema=None)
    finally:
        await sql_client.aclose()
        sql_client.close()
    ctx = SchemaContext(ds_type="snowflake")
    in_scope = {ctx.identity(ref.location)[1] for ref in scope.schemas}
    assert ctx.identity(SchemaLocation(name=sf_transient_schema))[1] in in_scope
    assert "INFORMATION_SCHEMA" not in in_scope


# ---------------------------------------------------------------------------
# A live name holding ``$`` (spec: models/table-names)
# ---------------------------------------------------------------------------

#: Unique on the shared account; the prefixed table never collides with another schema's under ``all_schemas``.
_DOLLAR = DollarSeed(sales=f"SALES_{_SUFFIX.upper()}", archive=f"ARCHIVE_{_SUFFIX.upper()}",
                     dollar_schema=f"APP${_SUFFIX.upper()}", orders=f"D{_SUFFIX.upper()}_ORDERS")


def _dollar_ddl(seed: DollarSeed) -> list[str]:
    def table(name: str, n: int) -> list[str]:
        values = ", ".join(f"({i})" for i in range(1, n + 1))
        return [f"CREATE TABLE {name} (id NUMBER(38,0) PRIMARY KEY)", f"INSERT INTO {name} VALUES {values}"]

    return [
        f"CREATE TRANSIENT SCHEMA {seed.sales}",
        f"CREATE TRANSIENT SCHEMA {seed.archive}",
        f"CREATE TRANSIENT SCHEMA {seed.dollar_schema}",
        *table(f"{seed.sales}.ORDERS$HIST", FOLDED_ROWS),
        *table(f'{seed.archive}."orders$hist"', EXACT_ROWS),
        *table(f"{seed.dollar_schema}.{seed.orders}", DOLLAR_SCHEMA_ROWS),
    ]


@pytest.fixture(scope="module")
def dollar_ds(sf_transient_schema: str):
    """A datasource on a server holding ``_DOLLAR``'s schemas and tables."""
    profile = _profile_or_skip()
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        if profile.get("database"):
            cur.execute(f"USE DATABASE {profile['database']}")
        for statement in _dollar_ddl(_DOLLAR):
            cur.execute(statement)
        yield DatasourceConfig(name="sf_test", type="snowflake", connection_name=_CONNECTION_NAME,
                               schema_name=sf_transient_schema)
    finally:
        try:
            for schema in (_DOLLAR.sales, _DOLLAR.archive, _DOLLAR.dollar_schema):
                cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        finally:
            cur.close()
            conn.close()


async def test_a_table_name_holding_a_dollar_sign(dollar_ds: DatasourceConfig, tmp_path) -> None:
    """Spec: models/table-names › A table name holding a dollar sign."""
    await check_dollar_table(dollar_ds, path=str(tmp_path), seed=_DOLLAR)


async def test_a_quoted_lower_case_dollar_name_stays_exact(dollar_ds: DatasourceConfig, tmp_path) -> None:
    """Spec: models/table-names › A quoted lower-case name holding a dollar sign stays exact."""
    await check_quoted_dollar_name(dollar_ds, path=str(tmp_path), seed=_DOLLAR)


async def test_a_schema_name_holding_a_dollar_sign(dollar_ds: DatasourceConfig, tmp_path) -> None:
    """Spec: models/table-names › A schema name holding a dollar sign."""
    await check_dollar_schema(dollar_ds, path=str(tmp_path), seed=_DOLLAR)


async def test_a_persisted_default_schema_holding_a_dollar_sign(dollar_ds: DatasourceConfig, tmp_path) -> None:
    """Spec: models/table-names › A persisted default schema holding a dollar sign."""
    ds = dollar_ds.model_copy(update={"name": "sf_dollar_default", "schema_name": _DOLLAR.dollar_schema.lower()})
    engine_factory.invalidate_engine(ds)
    try:
        await check_dollar_default_schema(ds, path=str(tmp_path), seed=_DOLLAR)
    finally:
        engine_factory.invalidate_engine(ds)


# ---------------------------------------------------------------------------
# Column names (spec: models/field-expressions, models/schema-drift)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def column_names(sf_transient_schema: str):
    """A datasource on the transient schema holding ``column_names.DDL``'s tables, and a statement runner."""
    profile = _profile_or_skip()
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()

    def run(statement: str) -> None:
        cur.execute(statement)
        conn.commit()

    try:
        if profile.get("database"):
            cur.execute(f"USE DATABASE {profile['database']}")
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for statement in column_names_fixture.DDL:
            run(statement)
        conn.commit()
        yield DatasourceConfig(name="sf_test", type="snowflake", connection_name=_CONNECTION_NAME,
                               schema_name=sf_transient_schema), run
    finally:
        cur.close()
        conn.close()


async def test_a_folded_dollar_column_reads_its_column(column_names, tmp_path) -> None:
    """Spec: models/field-expressions › A folded name holding a dollar sign; › A dollar-sign column is ingested."""
    await column_names_fixture.check_dollar_columns(column_names[0], path=str(tmp_path))


async def test_a_folded_column_and_its_quoted_twin(column_names, tmp_path) -> None:
    """Spec: models/field-expressions › A folded name and its quoted twin."""
    await column_names_fixture.check_folded_and_quoted_twin(column_names[0], path=str(tmp_path))


async def test_a_lone_quoted_lower_case_column_stays_exact(column_names, tmp_path) -> None:
    """Spec: models/field-expressions › A lone quoted lower-case name stays exact."""
    await column_names_fixture.check_lone_quoted_name(column_names[0], path=str(tmp_path))


async def test_a_column_with_a_space_is_summed(column_names, tmp_path) -> None:
    """Spec: models/field-expressions › A field reads its own column the same way in every position."""
    await column_names_fixture.check_unit_price_column(column_names[0], path=str(tmp_path))


async def test_keys_on_a_quoted_twin_key_its_field(column_names, tmp_path) -> None:
    """Spec: models/field-expressions › Every writer stores a field that reads back as its live column."""
    await column_names_fixture.check_keyed_quoted_twin(column_names[0], path=str(tmp_path))


async def test_dropping_a_quoted_twin_column(column_names, tmp_path) -> None:
    """Spec: models/schema-drift › Dropping a quoted twin."""
    ds, run = column_names
    await column_names_fixture.check_dropped_quoted_twin(ds, path=str(tmp_path), run=run)


async def test_adding_a_quoted_twin_column(column_names, tmp_path) -> None:
    """Spec: models/schema-drift › Adding a quoted twin."""
    ds, run = column_names
    await column_names_fixture.check_added_quoted_twin(ds, path=str(tmp_path), run=run)


# ---------------------------------------------------------------------------
# QUOTED_IDENTIFIERS_IGNORE_CASE (spec: models/table-names, models/schema-drift)
# ---------------------------------------------------------------------------


@pytest.fixture
def sf_ignoring_case(sf_datasource: DatasourceConfig):
    """``sf_datasource`` whose every connection the user set ``QUOTED_IDENTIFIERS_IGNORE_CASE`` on (never SLayer)."""
    ds = sf_datasource.model_copy(update={"name": "sf_ignore_case"})
    engine_factory.invalidate_engine(ds)
    engine = engine_factory.get_engine(ds)

    @event.listens_for(engine, "connect")
    def _ignore_case(dbapi_conn: Any, _rec: Any) -> None:
        cur = dbapi_conn.cursor()
        try:
            cur.execute("ALTER SESSION SET QUOTED_IDENTIFIERS_IGNORE_CASE = TRUE")
        finally:
            cur.close()

    try:
        yield ds
    finally:
        engine_factory.invalidate_engine(ds)


def _mixed_orders(schema: str, ds: DatasourceConfig) -> SlayerDataset:
    """``orders`` of ``schema`` (stored upper-case), spelled ``"Mixed".orders``."""
    return SlayerDataset(name="orders", source=f'"{schema.capitalize()}".orders', data_source=ds.name, fields=[
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
        DatasetField(name="quantity", expression="quantity", datatype=DataType.INTEGER),
    ])


async def _sf_validate(ds: DatasourceConfig, datasets: list[SlayerDataset]) -> list:
    sql_client = client.SlayerSQLClient(datasource=ds)
    try:
        return await validate_datasource(datasource=ds, datasets=datasets, client=sql_client)
    finally:
        await sql_client.aclose()
        sql_client.close()


async def test_quoted_identifiers_ignoring_case_compare_folded(sf_ignoring_case: DatasourceConfig,
                                                              sf_transient_schema: str) -> None:
    """Spec: models/schema-drift › Snowflake with quoted identifiers ignoring case."""
    assert await _sf_validate(sf_ignoring_case, [_mixed_orders(sf_transient_schema, sf_ignoring_case)]) == []


async def _sf_name_equality(ds: DatasourceConfig) -> Any:
    sql_client = client.SlayerSQLClient(datasource=ds)
    try:
        return await sql_client.name_equality()
    finally:
        await sql_client.aclose()
        sql_client.close()


async def test_the_name_equality_follows_the_session_parameter(sf_ignoring_case: DatasourceConfig) -> None:
    equality = await _sf_name_equality(sf_ignoring_case)
    assert equality.schema_key("Mixed") == equality.schema_key("MIXED")


async def test_the_name_equality_is_exact_by_default(sf_datasource: DatasourceConfig) -> None:
    equality = await _sf_name_equality(sf_datasource)
    assert equality.schema_key("Mixed") != equality.schema_key("MIXED")


def test_json_column_cells_are_the_servers_json_text(sf_datasource: DatasourceConfig) -> None:
    check_json_cells(
        sf_datasource,
        "SELECT PARSE_JSON('{\"a\":1}') AS o, PARSE_JSON('null') AS jn, NULL::VARIANT AS sn",
    )


# ---------------------------------------------------------------------------
# Reflected nullability and enforced non-null key members (spec: models/fk-ingestion)
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def non_null_ds(sf_transient_schema: str):
    profile = _profile_or_skip()
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    table = f"{sf_transient_schema}.nn_people"
    try:
        if profile.get("database"):
            cur.execute(f"USE DATABASE {profile['database']}")
        cur.execute(non_null_ddl(table, text="VARCHAR"))
        yield DatasourceConfig(name="sf_test", type="snowflake", connection_name=_CONNECTION_NAME,
                               schema_name=sf_transient_schema)
    finally:
        try:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        finally:
            cur.close()
            conn.close()


class TestSnowflakeNonNullIngestion(NonNullIngestionChecks):
    pass


# ---------------------------------------------------------------------------
# Conditioned relationships (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › The
# boundary instant, › Parity)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _sf_conditioned_tables(sf_transient_schema: str):
    """The conditioned-relationship tables, seeded once per module; tests only read them."""
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in conditioned_statements("snowflake"):
            cur.execute(stmt)
        conn.commit()
        yield cur
    finally:
        try:
            for table in conditioned_tables():
                cur.execute(f"DROP TABLE IF EXISTS {CONDITIONED_PREFIX}{table.name}")
            conn.commit()
        finally:
            cur.close()
            conn.close()


@pytest.fixture
def sf_conditioned(_sf_conditioned_tables, sf_datasource: DatasourceConfig, tmp_path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    for base in conditioned_datasets(data_source="sf_test"):
        run_sync(storage.save_dataset(base if base.source_queries else base.model_copy(update={"fields": [
            c if c.expression is not None else c.model_copy(update={"expression": c.name}) for c in base.fields]})))
    return SlayerQueryEngine(storage=storage)


def test_conditioned_tiers(sf_conditioned: SlayerQueryEngine) -> None:
    run_sync(check_tiers(sf_conditioned))


def test_a_joined_alias_hop_into_a_query_backed_dataset(sf_conditioned: SlayerQueryEngine) -> None:
    run_sync(check_query_backed_hop(sf_conditioned))


def test_conditioned_boundary_instant(sf_conditioned: SlayerQueryEngine) -> None:
    run_sync(check_boundary(sf_conditioned))


def test_conditioned_points(sf_conditioned: SlayerQueryEngine) -> None:
    run_sync(check_points(sf_conditioned))


def test_conditioned_native_and_generic_as_of_parity(sf_conditioned: SlayerQueryEngine) -> None:
    run_sync(check_parity(sf_conditioned, read="snowflake"))

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def _sf_to_many_tables(sf_transient_schema: str):
    """The to-many restriction tables, seeded once per module; tests only read them."""
    conn = snowflake.connector.connect(connection_name=_CONNECTION_NAME)
    cur = conn.cursor()
    try:
        cur.execute(f"USE SCHEMA {sf_transient_schema}")
        for stmt in to_many_statements("snowflake"):
            cur.execute(stmt)
        conn.commit()
        yield cur
    finally:
        try:
            for table in TO_MANY_TABLES:
                cur.execute(f"DROP TABLE IF EXISTS {TO_MANY_PREFIX}{table.name}")
            conn.commit()
        finally:
            cur.close()
            conn.close()


@pytest.fixture
def sf_to_many(_sf_to_many_tables, sf_datasource: DatasourceConfig, tmp_path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(sf_datasource))
    for base in to_many_datasets(data_source="sf_test"):
        run_sync(storage.save_dataset(base.model_copy(update={"fields": [
            c if c.expression is not None else c.model_copy(update={"expression": c.name}) for c in base.fields]})))
    return SlayerQueryEngine(storage=storage)


@pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
def test_a_restriction_across_a_to_many_relationship(sf_to_many: SlayerQueryEngine, name: str) -> None:
    run_sync(run_scenario(sf_to_many, name))
