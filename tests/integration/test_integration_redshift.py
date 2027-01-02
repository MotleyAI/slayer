"""Live integration tests for Redshift (spec: database/execution, models/list-columns, models/table-names, queries/*,
results/value-encoding).

Credentials come from ``$SLAYER_REDSHIFT_HOST`` / ``_USER`` / ``_PASSWORD`` (optional ``_DATABASE``, ``_PORT``), else
``~/.redshift/slayer_ci.env``; without them the module skips, and ``$SLAYER_REDSHIFT_REQUIRED=1`` turns the skip into a
failure. One ``slayer_test_<uuid12>`` schema per session is seeded through a plain connection and dropped at the end;
every query runs through engines SLayer builds.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import math
import statistics
import time
import uuid
from collections.abc import Callable, Generator, Iterator
from datetime import datetime, timezone
from datetime import time as dt_time
from decimal import Decimal
from typing import Any, NoReturn, cast
from urllib.parse import quote
from zoneinfo import ZoneInfo

import pytest
import sqlalchemy as sa
import sqlglot
from sqlalchemy import event
from sqlalchemy import exc as sa_exc
from sqlalchemy.engine.url import URL
from sqlalchemy.pool import QueuePool

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, RelationshipCardinality, TimeGranularity
from slayer.core.errors import UnsupportedServerFunctionError
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.core.value_codec import JsonText, encode_json
from slayer.database import client, engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.live_schema.schema_drift import IdempotentIngestResult, validate_datasource
from slayer.sql.dialects import RedshiftDialect
from slayer.sql.dialects.reflection import SchemaLocation, TableLocation
from slayer.storage.yaml_storage import YAMLStorage
from tests import _dev2530_fixtures as dev2530
from tests._array_agg_fixtures import check_array_agg
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._array_agg_fixtures import orders_statements as array_agg_statements
from tests._cast_fixtures import check_author_casts, check_try_cast_targets
from tests._dev1737_fixtures import DateCase, assert_case, check_server_scenarios, matrix_cases, matrix_query
from tests._dev1737_fixtures import all_datasets as date_datasets
from tests._dev1737_fixtures import server_seed_statements as date_statements
from tests._dev2000_fixtures import DST_NAIVE, naive, to_zone
from tests._dev2000_fixtures import NY as NY_ZONE
from tests._dev2018_fixtures import check_bucket_matrix, check_mixed
from tests._dev2018_fixtures import server_datasets as logical_type_datasets
from tests._dev2018_fixtures import server_statements as logical_type_statements
from tests._dev2018_fixtures import with_granularities as logical_type_granularities
from tests._dev2120_fixtures import (
    DOCS_ROWS,
    LIB,
    check_library,
    check_native_json,
    library_cases,
    contractors_dataset,
    contractors_statements,
    lib_dataset,
    server_literal,
)
from tests._dev2120_fixtures import server_table_statements as dev2120_table_statements
from tests._dev2137_fixtures import assignments_dataset, assignments_statements, check_lists
from tests._dev2457_fixtures import server_statements as window_statements
from tests._dev2457_fixtures import window_datasets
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
from tests._dev2457_matrix import CASE_IDS as WINDOW_CASE_IDS
from tests._dev2457_matrix import CASES as WINDOW_CASES
from tests._dev2457_matrix import WindowCase
from tests._dev2457_matrix import check_case as check_window_case
from tests._dotted_schema import (
    TABLE_COMMENT,
    DottedSchemaChecks,
    Seed,
    check_answers_without_drift,
    dotted_orders,
    sql_client,
)
from tests._list_mixed_numbers import check_mixed_numbers, mixed_numbers_dataset, mixed_numbers_statements
from tests._non_null_ingestion import NonNullIngestionChecks, non_null_ddl
from tests._reserved_alias_probe import keyword_universe, sa_statement_fails, unquoted_alias_failures
from tests.integration import _dev2458_matrix as dev2458
from tests.integration._one_request import MARKERS, PATHS, assert_one_request_each, run_three
from tests.integration._redshift_env import RedshiftCredentials, credentials, required

if not required():  # a required run fails on a missing driver
    pytest.importorskip("redshift_connector")
    pytest.importorskip("sqlalchemy_redshift")

import redshift_connector  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
import sqlalchemy_redshift  # noqa: F401  # ALLOW(import-not-top): optional DB driver, gated as above

_CREDS = credentials()
DS = "rs_test"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(_CREDS is None and not required(), reason="no Redshift credentials; skipping Redshift live tests"),
]


def _unavailable(reason: str) -> NoReturn:
    if required():
        pytest.fail(reason)
    pytest.skip(reason)


def _creds() -> RedshiftCredentials:
    if _CREDS is None:
        _unavailable("no SLAYER_REDSHIFT_* credentials and no ~/.redshift/slayer_ci.env")
    return _CREDS


def _plain_connection() -> Any:
    """An autocommit connection SLayer did not build: it seeds and changes data."""
    creds = _creds()
    try:
        conn = redshift_connector.connect(host=creds.host, port=creds.port, database=creds.database,
                                          user=creds.user, password=creds.password)
    except Exception as exc:  # noqa: BLE001 — any failure means no Redshift
        _unavailable(f"cannot connect to Redshift: {exc}")
    conn.autocommit = True
    return conn


def _run(conn: Any, statements: list[str]) -> None:
    cur = conn.cursor()
    try:
        for statement in statements:
            cur.execute(statement)
    finally:
        cur.close()


def _fetch(conn: Any, sql: str) -> list[tuple[Any, ...]]:
    cur = conn.cursor()
    try:
        cur.execute(sql)
        return [tuple(r) for r in cur.fetchall()]
    finally:
        cur.close()


# ---------------------------------------------------------------------------
# Session schema
# ---------------------------------------------------------------------------

_SEED = [
    "CREATE TABLE regions (id INTEGER PRIMARY KEY, name VARCHAR(64) NOT NULL)",
    "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR(64) NOT NULL, email VARCHAR(128) NOT NULL, "
    "region_id INTEGER REFERENCES regions(id))",
    "CREATE TABLE products (id INTEGER PRIMARY KEY, name VARCHAR(64) NOT NULL, category VARCHAR(64) NOT NULL, "
    "price NUMERIC(10,2) NOT NULL)",
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers(id), "
    "product_id INTEGER REFERENCES products(id), quantity INTEGER NOT NULL, status VARCHAR(32) NOT NULL, "
    "created_at TIMESTAMP NOT NULL, tags SUPER, payload SUPER)",
    "COMMENT ON TABLE orders IS 'All orders'",
    "COMMENT ON COLUMN orders.quantity IS 'Units ordered'",
    "INSERT INTO regions VALUES (1, 'US'), (2, 'EU'), (3, 'APAC')",
    "INSERT INTO customers VALUES (1, 'Acme', 'acme@example.com', 1), (2, 'Globex', 'globex@example.com', 2), "
    "(3, 'Initech', 'initech@example.com', 1)",
    "INSERT INTO products VALUES (1, 'Widget', 'tools', 9.99), (2, 'Gadget', 'tools', 19.99), "
    "(3, 'Doohickey', 'novelty', 4.99)",
    "INSERT INTO orders VALUES "
    "(1, 1, 1, 2, 'completed', '2024-01-15 10:00:00', JSON_PARSE('[\"a\", \"b\"]'), JSON_PARSE('{\"k\": 1}')), "
    "(2, 1, 2, 1, 'completed', '2024-01-20 11:00:00', JSON_PARSE('[\"b\"]'), JSON_PARSE('{\"k\": 2}')), "
    "(3, 2, 3, 5, 'pending', '2024-02-10 09:00:00', NULL, NULL), "
    "(4, 2, 1, 3, 'completed', '2024-02-15 14:00:00', JSON_PARSE('[]'), JSON_PARSE('{}')), "
    "(5, 3, 2, 1, 'cancelled', '2024-03-01 08:00:00', JSON_PARSE('[\"c\"]'), JSON_PARSE('{\"k\": \"x\"}')), "
    "(6, 3, 3, 4, 'pending', '2024-03-10 16:00:00', JSON_PARSE('[\"a\"]'), JSON_PARSE('{\"k\": 3}'))",
]
_QUANTITY_TOTAL = 16


@pytest.fixture(scope="session")
def rs_schema() -> Iterator[str]:
    conn = _plain_connection()
    schema = f"slayer_test_{uuid.uuid4().hex[:12]}"
    try:
        _run(conn, [f"CREATE SCHEMA {schema}", f"SET search_path TO {schema}", *_SEED])
        yield schema
    finally:
        try:
            _run(conn, [f"DROP SCHEMA IF EXISTS {schema} CASCADE"])
        finally:
            conn.close()


@pytest.fixture(scope="session")
def rs_seed(rs_schema: str) -> Iterator[Callable[[list[str]], None]]:
    """Runs statements in the session schema through a plain connection."""
    conn = _plain_connection()
    try:
        _run(conn, [f"SET search_path TO {rs_schema}"])
        yield lambda statements: _run(conn, statements)
    finally:
        conn.close()


def _url(driver: str) -> str:
    creds = _creds()
    return URL.create(f"redshift+{driver}", username=creds.user, password=creds.password, host=creds.host,
                      port=creds.port, database=creds.database).render_as_string(hide_password=False)


def _datasource(schema: str, *, form: str = "fields", name: str = DS) -> DatasourceConfig:
    """``form``: ``fields`` (typed fields), or ``redshift_connector`` / ``psycopg2`` (a ``connection_string``)."""
    if form == "fields":
        return DatasourceConfig.model_validate({"name": name, **_creds().fields(schema_name=schema)})
    return DatasourceConfig(name=name, type="redshift", connection_string=_url(form), schema_name=schema)


FORMS = ("fields", "redshift_connector", "psycopg2")
DRIVERS = ("redshift_connector", "psycopg2")


@pytest.fixture
def rs_datasource(rs_schema: str) -> DatasourceConfig:
    return _datasource(rs_schema)


@pytest.fixture
def rs_engine(rs_datasource: DatasourceConfig) -> sa.Engine:
    return engine_factory.get_engine(rs_datasource)


async def _ingest(ds: DatasourceConfig, **kwargs: Any) -> list[SlayerDataset]:
    sql = SlayerSQLClient(datasource=ds)
    try:
        return await ingestion.ingest_datasource_async(ds, client=sql, **kwargs)
    finally:
        await sql.aclose()
        sql.close()


def _ingest_idempotent(*, datasource: DatasourceConfig, storage: YAMLStorage, **scope: Any) -> IdempotentIngestResult:
    engine = SlayerQueryEngine(storage=storage)
    try:
        return engine.run_sync(ingest_datasource_idempotent(datasource=datasource, storage=storage,
                                                            client=engine.client_for(datasource), **scope))
    finally:
        engine.close()


def _field(name: str, datatype: DataType, **kw: Any) -> DatasetField:
    return DatasetField(name=name, expression=name, datatype=datatype, **kw)


@pytest.fixture
def rs_storage(rs_datasource: DatasourceConfig, tmp_path) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    datasets = [
        SlayerDataset(name="orders", source="orders", data_source=DS, default_time_dimension="created_at",
                      primary_key=["id"], fields=[
                          _field("id", DataType.INTEGER), _field("customer_id", DataType.INTEGER),
                          _field("product_id", DataType.INTEGER), _field("quantity", DataType.INTEGER),
                          _field("status", DataType.STRING), _field("created_at", DataType.DATETIME)],
                      relationships=[
                          DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
                          DatasetRelationship(to="products", from_columns=["product_id"], to_columns=["id"])]),
        SlayerDataset(name="customers", source="customers", data_source=DS, primary_key=["id"], fields=[
            _field("id", DataType.INTEGER), _field("name", DataType.STRING), _field("email", DataType.STRING),
            _field("region_id", DataType.INTEGER)],
            relationships=[DatasetRelationship(to="regions", from_columns=["region_id"], to_columns=["id"])]),
        SlayerDataset(name="products", source="products", data_source=DS, primary_key=["id"], fields=[
            _field("id", DataType.INTEGER), _field("name", DataType.STRING), _field("category", DataType.STRING),
            _field("price", DataType.FLOAT)]),
        SlayerDataset(name="regions", source="regions", data_source=DS, primary_key=["id"], fields=[
            _field("id", DataType.INTEGER), _field("name", DataType.STRING)]),
    ]
    for dataset in datasets:
        run_sync(storage.save_dataset(dataset))
    return storage


def _value(response: Any) -> Any:
    return next(iter(response.data[0].values()))


# ---------------------------------------------------------------------------
# End to end on every connection path (spec: database/execution › Redshift runs end to end)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("form", FORMS)
def test_end_to_end(rs_schema: str, form: str, tmp_path) -> None:
    ds = _datasource(rs_schema, form=form, name=f"rs_{form}")
    models = {m.name: m for m in run_sync(_ingest(ds, schema=rs_schema))}
    orders = models["orders"]
    assert orders.description == "All orders"
    assert orders.get_field("quantity").description == "Units ordered"  # pyright: ignore[reportOptionalMemberAccess]
    assert orders.get_field("created_at").datatype is DataType.DATETIME  # pyright: ignore[reportOptionalMemberAccess]
    assert orders.get_field("quantity").datatype is DataType.INTEGER  # pyright: ignore[reportOptionalMemberAccess]
    assert {r.to for r in orders.relationships} == {"customers", "products"}
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(ds))
    for model in models.values():
        run_sync(storage.save_dataset(model))
    engine = SlayerQueryEngine(storage=storage)
    try:
        response = run_sync(engine.execute(SlayerQuery(population="orders",
                                                       metrics=[QueryMetric(metric="sum(orders.quantity)")])))
    finally:
        engine.close()
        engine_factory.invalidate_engine(ds)
    assert int(_value(response)) == _QUANTITY_TOTAL


def test_reingest_is_idempotent(rs_datasource: DatasourceConfig, rs_schema: str, tmp_path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    first = _ingest_idempotent(datasource=rs_datasource, storage=storage, schema=rs_schema)
    second = _ingest_idempotent(datasource=rs_datasource, storage=storage, schema=rs_schema)
    assert not first.errors, (first.errors, second.errors)
    assert not second.errors, (first.errors, second.errors)
    assert not [a for a in second.additions if a.created or a.has_changes], second
    assert not second.skipped, second


def test_auto_ingest_discovers_joins(rs_datasource: DatasourceConfig, rs_schema: str) -> None:
    by_name = {m.name: m for m in run_sync(_ingest(rs_datasource, schema=rs_schema))}
    pairs = {r.to: tuple(r.column_pairs[0]) for r in by_name["orders"].relationships}
    assert pairs == {"customers": ("customer_id", "id"), "products": ("product_id", "id")}
    assert [r.to for r in by_name["customers"].relationships] == ["regions"]


# ---------------------------------------------------------------------------
# Queries, joins and invariants
# ---------------------------------------------------------------------------


def test_multi_hop_join(rs_storage: YAMLStorage) -> None:
    response = run_sync(SlayerQueryEngine(storage=rs_storage).execute(SlayerQuery(
        population="orders", dimensions=[QueryDimension(field="customers.regions.name")],
        metrics=[QueryMetric(metric="sum(orders.quantity)")])))
    assert {r["customers.regions.name"] for r in response.data} == {"US", "EU"}


@pytest.mark.parametrize("dimension", ["orders.status", "customers.regions.name", "products.category"])
def test_the_sum_of_groups_equals_the_total(rs_storage: YAMLStorage, dimension: str) -> None:
    engine = SlayerQueryEngine(storage=rs_storage)
    grouped = run_sync(engine.execute(SlayerQuery(population="orders", dimensions=[QueryDimension(field=dimension)],
                                                  metrics=[QueryMetric(metric="sum(orders.quantity)", alias="q")])))
    counts = run_sync(engine.execute(SlayerQuery(population="orders", dimensions=[QueryDimension(field=dimension)],
                                                 metrics=[QueryMetric(metric="count(orders.*)", alias="n")])))
    assert sum(int(r["q"]) for r in grouped.data) == _QUANTITY_TOTAL
    assert sum(int(r["n"]) for r in counts.data) == 6


def test_join_cardinality_is_detected(rs_storage: YAMLStorage) -> None:
    engine = SlayerQueryEngine(storage=rs_storage)
    try:
        report = run_sync(engine.detect_relationship_cardinality(data_source=DS, dataset="orders"))
    finally:
        engine.close()
    (finding,) = [f for f in report.findings if f.to == "customers"]
    assert finding.detected is RelationshipCardinality.MANY_TO_ONE


@pytest.mark.parametrize("granularity", [TimeGranularity.WEEK, TimeGranularity.MONTH, TimeGranularity.QUARTER])
def test_time_grains(rs_storage: YAMLStorage, granularity: TimeGranularity) -> None:
    response = run_sync(SlayerQueryEngine(storage=rs_storage).execute(SlayerQuery(
        population="orders", time_dimensions=[TimeDimension(field="orders.created_at", granularity=granularity)],
        metrics=[QueryMetric(metric="sum(orders.quantity)", alias="q")])))
    assert sum(int(r["q"]) for r in response.data) == _QUANTITY_TOTAL
    expected = {TimeGranularity.WEEK: 5, TimeGranularity.MONTH: 3, TimeGranularity.QUARTER: 1}[granularity]
    assert len(response.data) == expected


def test_time_shift(rs_storage: YAMLStorage) -> None:
    response = run_sync(SlayerQueryEngine(storage=rs_storage).execute(SlayerQuery(
        population="orders", time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
        metrics=[QueryMetric(metric="sum(orders.quantity)", alias="q"),
                 QueryMetric(metric="time_shift(sum(orders.quantity), -1, 'month')", alias="prev")])))
    by_q = [(int(r["q"]), None if r["prev"] is None else int(r["prev"])) for r in response.data]
    assert by_q == [(3, None), (8, 3), (5, 8)]


def test_rank_transforms(rs_storage: YAMLStorage) -> None:
    response = run_sync(SlayerQueryEngine(storage=rs_storage).execute(SlayerQuery(
        population="orders", dimensions=[QueryDimension(field="orders.status")],
        metrics=[QueryMetric(metric="sum(orders.quantity)"),
                 QueryMetric(metric="rank(sum(orders.quantity), direction='desc')", alias="r")])))
    assert {int(r["r"]) for r in response.data} == {1, 2, 3}


def test_try_cast_integer_targets(rs_storage: YAMLStorage) -> None:
    # Decision 39: json_value over JSON text is refused on Redshift.
    run_sync(check_try_cast_targets(SlayerQueryEngine(storage=rs_storage), dataset="orders", json_text=False))


def test_author_casts(rs_storage: YAMLStorage) -> None:
    run_sync(check_author_casts(SlayerQueryEngine(storage=rs_storage), dataset="orders"))


_NINES = "9" * 38
#: Text Redshift's own TRY_CAST raises on (not a number, past 10^38, past 38 digits), and the rounding edges.
_TEXT_DECIMALS: list[tuple[str, str, Decimal | None]] = [
    ("abc", "DECIMAL(10,2)", None), ("-", "DECIMAL(10,2)", None), ("", "DECIMAL(10,2)", None),
    ("1e38", "DECIMAL(38,0)", None), ("1e400", "DECIMAL(38,0)", None),
    ("0." + "0" * 44 + "1", "DECIMAL(38,0)", Decimal(0)), ("1e-50", "DECIMAL(38,10)", Decimal(0)),
    (f"{_NINES}.6", "DECIMAL(38,0)", None), (f"{_NINES}.4", "DECIMAL(38,0)", Decimal(_NINES)),
    ("-12.345", "DECIMAL(10,2)", Decimal("-12.35")), (" +1.2345e1 ", "DECIMAL(10,2)", Decimal("12.35")),
    ("99.96", "DECIMAL(3,1)", None), ("9.96", "DECIMAL(3,1)", Decimal("10.0")), ("0.996", "DECIMAL(2,2)", None),
    (".5", "DECIMAL", Decimal("0.5")), ("-0.004", "DECIMAL(10,2)", Decimal(0)), ("1.", "DECIMAL(10,2)", Decimal(1)),
    # Exponent text: ties, the largest value rounding past ``p``, Redshift's widest scale (37), a bare point.
    ("-0.5e0", "DECIMAL(1,0)", Decimal(-1)), ("-9.5e0", "DECIMAL(1,0)", None), ("9.4e0", "DECIMAL(1,0)", Decimal(9)),
    ("5e-38", "DECIMAL(38,37)", Decimal("1e-37")), ("4e-38", "DECIMAL(38,37)", Decimal(0)),
    ("1.e0", "DECIMAL(10,2)", Decimal(1)), (".5e1", "DECIMAL(10,2)", Decimal(5)),
    (f"{_NINES}.6e0", "DECIMAL(38,0)", None), ("-1e-2147483649", "DECIMAL(10,2)", Decimal(0)),
]


def test_text_try_cast_to_decimal(rs_storage: YAMLStorage) -> None:
    """TRY_CAST of text to DECIMAL yields NULL, never an error, and rounds half away from zero."""
    metrics = [{"metric": f"max(TRY_CAST('{text}' AS {to}))", "alias": f"c{i}"}
               for i, (text, to, _) in enumerate(_TEXT_DECIMALS)]
    response = run_sync(SlayerQueryEngine(storage=rs_storage).execute(
        SlayerQuery.model_validate({"population": "orders", "metrics": metrics})))
    (row,) = response.data
    got = {text: None if row[f"c{i}"] is None else Decimal(row[f"c{i}"]) for i, (text, _, _) in enumerate(_TEXT_DECIMALS)}
    assert got == {text: expected for text, _, expected in _TEXT_DECIMALS}


def test_explain(rs_storage: YAMLStorage) -> None:
    response = run_sync(SlayerQueryEngine(storage=rs_storage).execute(
        query=SlayerQuery(population="orders", metrics=[QueryMetric(metric="sum(orders.quantity)")]), explain=True))
    assert len(response.data) >= 1


# ---------------------------------------------------------------------------
# CORR / COVAR edge cases (decision 28)
# ---------------------------------------------------------------------------

_STATS: dict[str, list[tuple[float | None, float | None]]] = {
    "nulls": [(1.0, 2.0), (2.0, None), (None, 3.0), (3.0, 5.0), (4.0, 4.0)],
    "one": [(1.0, 1.0)],
    "flat": [(2.0, 1.0), (2.0, 5.0), (2.0, 9.0)],
    "big": [(1e9 + i, 2 * (1e9 + i) + (i % 3)) for i in range(20)],
}


def _expected_stats(pairs: list[tuple[float | None, float | None]]) -> dict[str, float | None]:
    full = [(x, y) for x, y in pairs if x is not None and y is not None]
    xs, ys = [p[0] for p in full], [p[1] for p in full]
    n = len(full)
    pop = statistics.fmean([(x - statistics.fmean(xs)) * (y - statistics.fmean(ys)) for x, y in full]) if n else None
    samp = None if n < 2 else pop * n / (n - 1)  # pyright: ignore[reportOptionalOperand]
    spread = n >= 2 and statistics.pvariance(xs) > 0 and statistics.pvariance(ys) > 0
    return {"corr": statistics.correlation(xs, ys) if spread else None, "covar_pop": pop, "covar_samp": samp}


@pytest.fixture(scope="module")
def _stats_table(rs_seed: Callable[[list[str]], None]) -> None:
    rows = ", ".join(f"('{grp}', {'NULL' if x is None else repr(x)}, {'NULL' if y is None else repr(y)})"
                     for grp, pairs in _STATS.items() for x, y in pairs)
    rs_seed(["CREATE TABLE stats (grp VARCHAR(16), x DOUBLE PRECISION, y DOUBLE PRECISION)",
             f"INSERT INTO stats VALUES {rows}"])


def test_corr_and_covariance_edge_cases(_stats_table: None, rs_datasource: DatasourceConfig, tmp_path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    run_sync(storage.save_dataset(SlayerDataset(name="stats", source="stats", data_source=DS, fields=[
        _field("grp", DataType.STRING), _field("x", DataType.FLOAT), _field("y", DataType.FLOAT)])))
    response = run_sync(SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "population": "stats", "dimensions": ["stats.grp"],
        "metrics": [{"metric": f"{fn}(stats.x, other=stats.y)", "alias": fn} for fn in ("corr", "covar_pop",
                                                                                       "covar_samp")]})))
    failures = []
    for row in response.data:
        for fn, expected in _expected_stats(_STATS[row["stats.grp"]]).items():
            got = row[fn]
            if expected is None or got is None:
                ok = expected is None and got is None
            else:
                ok = math.isclose(float(got), expected, rel_tol=1e-6, abs_tol=1e-9)
            if not ok:
                failures.append(f"{row['stats.grp']} {fn}: got {got!r}, expected {expected!r}")
    assert len(response.data) == len(_STATS)
    assert not failures, failures


# ---------------------------------------------------------------------------
# Time zones (spec: queries/time-zones)
# ---------------------------------------------------------------------------

_EVENTS = ["2025-01-01 03:30:00", "2024-03-10 06:30:00", "2024-03-10 07:30:00", "2024-11-03 05:30:00",
           "2024-11-03 06:30:00"]
_NY = ZoneInfo("America/New_York")


@pytest.fixture(scope="module")
def _tz_table(rs_seed: Callable[[list[str]], None]) -> None:
    values = ", ".join(f"({i}, '{at}')" for i, at in enumerate(_EVENTS, start=1))
    rs_seed(["CREATE TABLE tz_events (id INTEGER, at TIMESTAMP)", f"INSERT INTO tz_events VALUES {values}"])


def test_time_zone_conversion(_tz_table: None, rs_datasource: DatasourceConfig, tmp_path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    run_sync(storage.save_dataset(SlayerDataset(name="ev", source="tz_events", data_source=DS, primary_key=["id"],
                                                fields=[_field("id", DataType.INTEGER),
                                                        _field("at", DataType.DATETIME, time_zone="UTC")])))
    response = run_sync(SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "population": "ev", "time_zone": "America/New_York", "dimensions": ["ev.id"],
        "time_dimensions": [{"field": "ev.at", "granularity": "hour"}]})))
    local = {i: datetime.fromisoformat(at).replace(tzinfo=timezone.utc).astimezone(_NY).replace(
        minute=0, tzinfo=None) for i, at in enumerate(_EVENTS, start=1)}
    got = {int(r["ev.id"]): next(v for k, v in r.items() if k != "ev.id") for r in response.data}
    assert {i: v.replace(tzinfo=None) if isinstance(v, datetime) else v for i, v in got.items()} == local, response.sql


def test_skipped_and_repeated_local_times(rs_seed: Callable[[list[str]], None], rs_datasource: DatasourceConfig,
                                          tmp_path) -> None:
    """Spec: queries/time-zones › DST resolves by the Postgres rule."""
    values = ", ".join(f"({i}, '{text}')" for i, text in DST_NAIVE.items())
    rs_seed(["CREATE TABLE dst_local (id INTEGER, local_at TIMESTAMP)", f"INSERT INTO dst_local VALUES {values}"])
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    run_sync(storage.save_dataset(SlayerDataset(
        name="dst", source="dst_local", data_source=DS, primary_key=["id"],
        fields=[_field("id", DataType.INTEGER), _field("local_at", DataType.DATETIME, time_zone=NY_ZONE)])))
    response = run_sync(SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
        "population": "dst", "time_zone": "UTC", "dimensions": ["dst.id", "dst.local_at"]})))
    got = {int(r["dst.id"]): naive(r["dst.local_at"]) for r in response.data}
    assert got == {i: to_zone(naive(text), "UTC", source=NY_ZONE) for i, text in DST_NAIVE.items()}, response.sql
    assert {str(v) for v in got.values()} == {"2025-03-09 07:30:00", "2024-11-03 06:30:00"}


# ---------------------------------------------------------------------------
# Time of day (spec: queries/time-of-day › One value everywhere)
# ---------------------------------------------------------------------------


@pytest.fixture
def rs_shifts(rs_seed: Callable[[list[str]], None], rs_datasource: DatasourceConfig,
              tmp_path) -> Iterator[SlayerQueryEngine]:
    rs_seed(["CREATE TABLE shifts (id INTEGER PRIMARY KEY, starts_at TIME, label VARCHAR(20))",
             "INSERT INTO shifts VALUES (1, '09:30:00', '10:30:00'), (2, '17:00:00.25', 'b'), (3, NULL, 'c')"])
    try:
        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(rs_datasource))
        run_sync(storage.save_dataset(SlayerDataset(name="shifts", source="shifts", data_source=DS,
                                                    primary_key=["id"], fields=[
                                                        _field("id", DataType.INTEGER),
                                                        _field("starts_at", DataType.TIME),
                                                        _field("label", DataType.STRING)])))
        yield SlayerQueryEngine(storage=storage)
    finally:
        rs_seed(["DROP TABLE IF EXISTS shifts"])


def _shift_value(engine: SlayerQueryEngine, expression: str) -> Any:
    response = run_sync(engine.execute(SlayerQuery.model_validate({
        "population": "shifts", "dimensions": [{"field": expression, "alias": "v"}], "filters": ["shifts.id = 1"]})))
    assert len(response.data) == 1, response.sql
    return response.data[0]["v"]


@pytest.mark.parametrize(("expression", "expected"), [
    ("TIME '10:30:00.123456'", dt_time(10, 30, 0, 123456)), ("CAST('10:30:00' AS TIME)", dt_time(10, 30)),
    ("CAST(shifts.label AS TIME)", dt_time(10, 30)), ("date_part('hour', TIME '10:30:00')", 10),
    ("EXTRACT(MINUTE FROM shifts.starts_at)", 30), ("shifts.starts_at", dt_time(9, 30)),
])
def test_a_time_of_day_construct(rs_shifts: SlayerQueryEngine, expression: str, expected: Any) -> None:
    got = _shift_value(rs_shifts, expression)
    if isinstance(expected, int):
        assert int(got) == expected
    else:
        assert type(got) is dt_time, (got, expected)
        assert got == expected, (got, expected)


def test_a_time_column_orders_and_aggregates(rs_shifts: SlayerQueryEngine) -> None:
    response = run_sync(rs_shifts.execute(SlayerQuery.model_validate({
        "population": "shifts", "metrics": [{"metric": "min(shifts.starts_at)", "alias": "lo"},
                                            {"metric": "max(shifts.starts_at)", "alias": "hi"}]})))
    assert response.data == [{"lo": dt_time(9, 30), "hi": dt_time(17, 0, 0, 250000)}], response.sql


def test_the_clock_is_a_time_of_day(rs_shifts: SlayerQueryEngine) -> None:
    assert type(_shift_value(rs_shifts, "current_time()")) is dt_time


# ---------------------------------------------------------------------------
# Portable library and JSON (spec: queries/scalar-functions, queries/json)
# ---------------------------------------------------------------------------


@pytest.fixture
def rs_lib(rs_seed: Callable[[list[str]], None], rs_datasource: DatasourceConfig, tmp_path) -> Iterator[YAMLStorage]:
    rows = ", ".join(f"({rid}, {_super_literal(doc)})" for rid, doc in DOCS_ROWS)
    try:
        rs_seed([*dev2120_table_statements(LIB, dialect="redshift"),
                 "CREATE TABLE docs (id INTEGER, payload SUPER)", f"INSERT INTO docs VALUES {rows}"])
        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(rs_datasource))
        base = lib_dataset(data_source=DS)
        run_sync(storage.save_dataset(base.model_copy(update={
            "fields": [c.model_copy(update={"expression": c.name}) for c in base.fields]})))
        for model in run_sync(_ingest(rs_datasource, include_tables=["docs"])):
            run_sync(storage.save_dataset(model))
        yield storage
    finally:
        rs_seed(["DROP TABLE IF EXISTS lib", "DROP TABLE IF EXISTS docs"])


def _super_literal(text: str | None) -> str:
    return "NULL" if text is None else f"JSON_PARSE({server_literal(text, kind='TEXT', dialect='redshift')})"


_TEXT_JSON = re.compile(r"\blib\.(payload|doc)\b")


def test_library(rs_lib: YAMLStorage) -> None:
    """Every library case; one over JSON text is refused (spec: queries/json › Redshift JSON text is refused)."""
    engine = SlayerQueryEngine(storage=rs_lib)
    text_json = [c for c in library_cases() if _TEXT_JSON.search(c.expr)]
    assert text_json
    run_sync(check_library(engine, cases=[c for c in library_cases() if c not in text_json]))
    run_sync(check_library(engine, cases=text_json, gated=frozenset(n for c in text_json for n in c.covers),
                           refusal="json_value"))


def test_super_json_column(rs_lib: YAMLStorage) -> None:
    """Spec: queries/json › Redshift SUPER."""
    run_sync(check_native_json(SlayerQueryEngine(storage=rs_lib)))


def test_text_compares_with_numbers_through_try_cast(rs_seed: Callable[[list[str]], None],
                                                     rs_datasource: DatasourceConfig, tmp_path) -> None:
    """Spec: queries/scalar-functions › Redshift reads text as a number through TRY_CAST."""
    rs_seed(["CREATE TABLE amounts (id INTEGER, amount_txt VARCHAR(16))",
             "INSERT INTO amounts VALUES (1, '150'), (2, '50'), (3, 'n/a')"])
    try:
        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(rs_datasource))
        run_sync(storage.save_dataset(SlayerDataset(name="amounts", source="amounts", data_source=DS, fields=[
            _field("id", DataType.INTEGER), _field("amount_txt", DataType.STRING)])))
        response = run_sync(SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
            "population": "amounts", "dimensions": ["amounts.id"], "filters": ["amounts.amount_txt > 100"]})))
    finally:
        rs_seed(["DROP TABLE IF EXISTS amounts"])
    assert [int(r["amounts.id"]) for r in response.data] == [1]
    assert response.sql is not None
    sqlglot.parse_one(response.sql, read="redshift")


@pytest.mark.parametrize("driver", DRIVERS)
def test_super_cells_are_the_servers_json_text(rs_schema: str, driver: str) -> None:
    """Spec: results/value-encoding › Redshift SUPER cells."""
    ds = _datasource(rs_schema, form=driver, name=f"rs_json_{driver}")
    sql = ("SELECT JSON_PARSE('{\"a\":1}') AS o, JSON_PARSE('\"abc\"') AS s, JSON_PARSE('null') AS jn, "
           "CAST(NULL AS SUPER) AS sn")
    sql_client = SlayerSQLClient(datasource=ds)

    async def _async_rows() -> list[dict[str, Any]]:
        try:
            return (await sql_client.execute(sql)).rows
        finally:
            await sql_client.aclose()

    try:
        sync_rows = sql_client.execute_sync(sql).rows
        async_rows = asyncio.run(_async_rows())
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)
    assert sync_rows == async_rows
    (row,) = sync_rows
    assert isinstance(row["o"], JsonText)
    assert json.loads(row["o"]) == {"a": 1}
    assert isinstance(row["s"], JsonText)
    assert row["s"] == '"abc"'
    assert row["jn"] is None
    assert row["sn"] is None
    assert json.loads(encode_json(row)) == {"o": {"a": 1}, "s": "abc", "jn": None, "sn": None}


# ---------------------------------------------------------------------------
# Logical bucket types (spec: queries/time-buckets)
# ---------------------------------------------------------------------------


@pytest.fixture
def rs_logical_types(rs_seed: Callable[[list[str]], None], rs_datasource: DatasourceConfig,
                     tmp_path) -> Iterator[YAMLStorage]:
    rs_seed(logical_type_statements("redshift"))
    try:
        storage = YAMLStorage(base_dir=str(tmp_path))
        run_sync(storage.save_datasource(logical_type_granularities(rs_datasource)))
        for model in logical_type_datasets(data_source=DS):
            run_sync(storage.save_dataset(model.model_copy(update={
                "fields": [c.model_copy(update={"expression": c.name}) for c in model.fields]})))
        yield storage
    finally:
        rs_seed(["DROP TABLE IF EXISTS bk", "DROP TABLE IF EXISTS mx"])


def test_logical_bucket_types(rs_logical_types: YAMLStorage) -> None:
    engine = SlayerQueryEngine(storage=rs_logical_types)
    run_sync(check_bucket_matrix(engine, backend="redshift", data_source=DS))
    run_sync(check_mixed(engine, backend="redshift", data_source=DS))


# ---------------------------------------------------------------------------
# Lists on SUPER (spec: models/list-columns, queries/list-functions, queries/list-children, aggregations/*)
# ---------------------------------------------------------------------------

_SHAPES = {
    "ints": ["[1, 2]", "[3]", None],
    "nonint": ["[1, 1.5]"],
    "bools": ["[true, false]"],
    "strs": ["[\"a\", \"b\"]"],
    "mixed": ["[\"a\", 1]"],
    "objs": ["[{\"k\": 1}]"],
    "nested": ["[[1], [2]]"],
    "empties": ["[]", "[null]"],
    "nonarray": ["[1]", "{\"a\": 1}"],
    "scalar": ["[1]", "5"],
    "allnull": [None],
}
_SHAPE_TYPES = {
    "ints": (DataType.ARRAY, DataType.INTEGER), "nonint": (DataType.ARRAY, DataType.FLOAT),
    "bools": (DataType.ARRAY, DataType.BOOLEAN), "strs": (DataType.ARRAY, DataType.STRING),
    "mixed": (DataType.ARRAY, DataType.STRING), "objs": (DataType.ARRAY, DataType.OPAQUE),
    "nested": (DataType.ARRAY, DataType.OPAQUE), "empties": (DataType.ARRAY, DataType.OPAQUE),
}
_JSON_SHAPES = ("nonarray", "scalar", "allnull")


def _super(value: str | None) -> str:
    return "NULL" if value is None else f"JSON_PARSE('{value}')"


@pytest.fixture(scope="module")
def _rs_list_tables(rs_seed: Callable[[list[str]], None]) -> None:
    depth = max(len(v) for v in _SHAPES.values())
    rows = [", ".join([str(i), *(_super(v[i] if i < len(v) else None) for v in _SHAPES.values())])
            for i in range(depth)]
    rs_seed([*contractors_statements(dialect="redshift"), *assignments_statements(dialect="redshift"),
             *mixed_numbers_statements(dialect="redshift"),
             f"CREATE TABLE shapes (id INTEGER, {', '.join(f'{c} SUPER' for c in _SHAPES)})",
             f"INSERT INTO shapes VALUES {', '.join(f'({r})' for r in rows)}",
             "CREATE TABLE no_rows (id INTEGER, tags SUPER)",
             *array_agg_statements(dialect="redshift", table="array_agg_orders")])


@pytest.fixture
def rs_lists(_rs_list_tables: None, rs_datasource: DatasourceConfig, tmp_path) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    for base in (contractors_dataset(data_source=DS), assignments_dataset(data_source=DS)):
        run_sync(storage.save_dataset(base.model_copy(update={
            "fields": [c.model_copy(update={"expression": c.name}) for c in base.fields]})))
    run_sync(storage.save_dataset(mixed_numbers_dataset(data_source=DS, explicit_sql=True)))
    run_sync(storage.save_dataset(array_agg_orders(data_source=DS, sql_table="array_agg_orders")))
    return storage


def test_lists(rs_lists: YAMLStorage) -> None:
    run_sync(check_lists(SlayerQueryEngine(storage=rs_lists), dialect="redshift"))


def test_mixed_numeric_lists(rs_lists: YAMLStorage) -> None:
    run_sync(check_mixed_numbers(SlayerQueryEngine(storage=rs_lists)))


def test_array_agg_same_value(rs_lists: YAMLStorage) -> None:
    """Spec: aggregations/array-agg › Same value on every supporting database."""
    run_sync(check_array_agg(SlayerQueryEngine(storage=rs_lists)))


def _types(ds: DatasourceConfig, table: str) -> dict[str, tuple[DataType | None, DataType | None]]:
    (model,) = run_sync(_ingest(ds, include_tables=[table]))
    return {c.name: (c.datatype, c.element_type) for c in model.fields if c.name != "id"}


def test_super_arrays_get_an_inferred_element_type(rs_lists: YAMLStorage, rs_datasource: DatasourceConfig) -> None:
    """Spec: models/list-columns › Redshift SUPER arrays get an inferred element type (every shape)."""
    got = _types(rs_datasource, "shapes")
    assert {c: got[c] for c in _SHAPE_TYPES} == _SHAPE_TYPES
    for column in _JSON_SHAPES:
        assert got[column][0] is not DataType.ARRAY, (column, got[column])
    assert _types(rs_datasource, "no_rows")["tags"][0] is not DataType.ARRAY
    assert _types(rs_datasource, "contractors")["scores"] == (DataType.ARRAY, DataType.INTEGER)


def test_a_non_array_super_column_reads_as_json(rs_lists: YAMLStorage, rs_datasource: DatasourceConfig) -> None:
    (model,) = run_sync(_ingest(rs_datasource, include_tables=["shapes"]))
    run_sync(rs_lists.save_dataset(model))
    response = run_sync(SlayerQueryEngine(storage=rs_lists).execute(SlayerQuery.model_validate({
        "population": "shapes", "dimensions": ["shapes.id", {"field": "json_value(shapes.nonarray, '$.a')",
                                                             "alias": "a"}]})))
    assert {int(r["shapes.id"]): r["a"] for r in response.data} == {0: None, 1: "1", 2: None}


def test_a_json_key_with_an_upper_case_letter_is_refused(rs_lists: YAMLStorage, rs_seed: Callable[[list[str]], None],
                                                          rs_datasource: DatasourceConfig) -> None:
    """A SUPER key navigates folded to lower case: an upper-case key is refused, never read as NULL."""
    rs_seed(["DROP TABLE IF EXISTS cased_keys", "CREATE TABLE cased_keys (id INTEGER, j SUPER)",
             "INSERT INTO cased_keys VALUES (1, JSON_PARSE('{\"orderId\": 1, \"orderid\": 2}'))"])
    try:
        (model,) = run_sync(_ingest(rs_datasource, include_tables=["cased_keys"]))
        run_sync(rs_lists.save_dataset(model))
        engine = SlayerQueryEngine(storage=rs_lists)

        def read(key: str) -> list[Any]:
            response = run_sync(engine.execute(SlayerQuery.model_validate({
                "population": "cased_keys",
                "dimensions": [{"field": f"json_value(cased_keys.j, '$.{key}')", "alias": "v"}]})))
            return [r["v"] for r in response.data]

        assert read("orderid") == ["2"]
        with pytest.raises(UnsupportedServerFunctionError, match="orderId"):
            read("orderId")
    finally:
        rs_seed(["DROP TABLE IF EXISTS cased_keys"])


def test_reingest_retypes_super_columns(rs_lists: YAMLStorage, rs_seed: Callable[[list[str]], None],
                                        rs_datasource: DatasourceConfig) -> None:
    """Spec: models/list-columns › A JSON column re-typed to a list; Re-ingest re-infers only an opaque element type;
    A list column stays a list."""
    rs_seed(["DROP TABLE IF EXISTS retyped",
             "CREATE TABLE retyped (id INTEGER, j SUPER, opaque SUPER, typed SUPER, kept SUPER)",
             "INSERT INTO retyped VALUES (1, JSON_PARSE('{\"a\": 1}'), JSON_PARSE('[]'), JSON_PARSE('[1]'), "
             "JSON_PARSE('[\"x\"]'))"])
    try:
        _ingest_idempotent(datasource=rs_datasource, storage=rs_lists, include_tables=["retyped"])
        model = run_sync(rs_lists.get_dataset("retyped", data_source=DS))
        assert model is not None
        j = model.get_field("j")
        assert j is not None
        assert j.datatype is not DataType.ARRAY
        run_sync(rs_lists.save_dataset(model.model_copy(update={
            "fields": [f.model_copy(update={"description": "payload", "allowed_aggregations": ["count", "max"]})
                       if f.name == "j" else f for f in model.fields],
            "metrics": [DatasetMetric(name="top_j", expression="max(retyped.j)")]})))
        rs_seed(["UPDATE retyped SET j = JSON_PARSE('[\"go\", \"sql\"]'), opaque = JSON_PARSE('[7]'), "
                 "typed = JSON_PARSE('[1, \"s\"]'), kept = JSON_PARSE('{\"o\": 1}')"])
        result = _ingest_idempotent(datasource=rs_datasource, storage=rs_lists, include_tables=["retyped"])
        reloaded = run_sync(rs_lists.get_dataset("retyped", data_source=DS))
    finally:
        rs_seed(["DROP TABLE IF EXISTS retyped"])
    assert reloaded is not None
    fields = {f.name: f for f in reloaded.fields}
    assert (fields["j"].datatype, fields["j"].element_type) == (DataType.ARRAY, DataType.STRING)
    assert fields["j"].description == "payload"
    assert list(fields["j"].allowed_aggregations or []) == ["count"]
    assert [d.name for d in result.broken_dependents] == ["top_j"]
    assert fields["opaque"].element_type is DataType.INTEGER
    assert fields["typed"].element_type is DataType.INTEGER
    assert (fields["kept"].datatype, fields["kept"].element_type) == (DataType.ARRAY, DataType.STRING)


_DAYS = ["2024-03-01", "2024-01-02", None, "2024-01-02"]
_ATS = ["2024-01-02 03:04:05", "2023-12-31 23:59:59", None, "2024-01-02 03:04:05"]


@pytest.fixture(scope="module")
def _rs_dated_table(rs_seed: Callable[[list[str]], None]) -> None:
    values = ", ".join(f"({i}, {'NULL' if d is None else repr(d)}, {'NULL' if a is None else repr(a)})"
                       for i, (d, a) in enumerate(zip(_DAYS, _ATS), start=1))
    rs_seed(["CREATE TABLE dated (id INTEGER, day DATE, at TIMESTAMP)", f"INSERT INTO dated VALUES {values}"])


@pytest.fixture
def rs_dated(_rs_dated_table: None, rs_datasource: DatasourceConfig, tmp_path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    run_sync(storage.save_dataset(SlayerDataset(name="dated", source="dated", data_source=DS, primary_key=["id"],
                                                fields=[_field("id", DataType.INTEGER), _field("day", DataType.DATE),
                                                        _field("at", DataType.DATETIME)])))
    return SlayerQueryEngine(storage=storage)


@pytest.mark.parametrize(("column", "values", "parse"), [
    ("day", _DAYS, lambda v: datetime.fromisoformat(v).date()), ("at", _ATS, datetime.fromisoformat)])
def test_collected_dates_round_trip_in_order(rs_dated: SlayerQueryEngine, column: str, values: list[str | None],
                                             parse: Callable[[str], Any]) -> None:
    """Decision 20: DATE / TIMESTAMP elements round-trip, ordered by value, equal by value, and as JSON."""
    expected = sorted({parse(v) for v in values if v is not None})
    response = run_sync(rs_dated.execute(SlayerQuery.model_validate({
        "population": "dated", "metrics": [
            {"metric": f"collect(dated.{column})", "alias": "c"},
            {"metric": f"length(collect(dated.{column}))", "alias": "n"},
        ]})))
    [row] = response.data
    assert row["c"] == expected, response.sql
    assert [type(v) for v in row["c"]] == [type(expected[0])] * len(expected)
    assert int(row["n"]) == len(expected)
    assert json.loads(encode_json(row["c"])) == [v.isoformat() for v in expected]


def test_a_list_column_through_a_stage(rs_lists: YAMLStorage) -> None:
    """Decision 21: SUPER list cells decode on stage results too."""
    response = run_sync(SlayerQueryEngine(storage=rs_lists).execute([
        {"name": "s", "population": "contractors", "dimensions": ["contractors.id", "contractors.skills"],
         "distinct_dimension_values": False},
        {"population": "s", "dimensions": ["s.id", "s.skills"], "filters": ["s.id = 1"]},
    ]))
    assert response.data == [{"s.id": 1, "s.skills": ["go", "sql"]}], response.sql


@pytest.fixture(scope="module")
def _rs_big_table(rs_seed: Callable[[list[str]], None]) -> None:
    rs_seed(["CREATE TABLE big AS WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 17000) "
             "SELECT n, CAST(n || REPEAT('x', 1000) AS VARCHAR(1010)) AS s FROM r"])  # distinct, so collect keeps all


@pytest.mark.parametrize("measure", ["collect(big.s)", "ARRAY_AGG(big.s)"])
def test_an_oversized_list_fails_with_the_databases_error(_rs_big_table: None, rs_datasource: DatasourceConfig,
                                                          tmp_path, measure: str) -> None:
    """Spec: models/list-columns › An oversized collected list."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    run_sync(storage.save_dataset(SlayerDataset(name="big", source="big", data_source=DS, fields=[
        _field("n", DataType.INTEGER), _field("s", DataType.STRING)])))
    query = SlayerQuery.model_validate({"population": "big", "metrics": [{"metric": measure, "alias": "l"}]})
    pending = SlayerQueryEngine(storage=storage).execute(query)
    with pytest.raises(Exception, match="LISTAGG limit"):
        run_sync(pending)


# ---------------------------------------------------------------------------
# Windows and percentiles (spec: queries/window-functions, aggregations/distinct-and-percentiles)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def _rs_window_tables(rs_seed: Callable[[list[str]], None]) -> None:
    rs_seed([*dev2530.server_statements("redshift"), *dev2458.statements(dialect="redshift")])


@pytest.fixture
def rs_windows(_rs_window_tables: None, rs_datasource: DatasourceConfig, tmp_path) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    for model in dev2530.server_datasets(data_source=DS):
        run_sync(storage.save_dataset(model.model_copy(update={
            "fields": [c if c.expression else c.model_copy(update={"expression": c.name}) for c in model.fields]})))
    return SlayerQueryEngine(storage=storage)


@pytest.mark.parametrize("case", dev2530.OFFSET_CASES, ids=lambda c: c.case_id)
def test_window_offset_functions(rs_windows: SlayerQueryEngine, case: WindowCase) -> None:
    run_sync(check_window_case(rs_windows, case))


@pytest.mark.parametrize("check", [dev2530.check_peer_groups_share_a_value, dev2530.check_orderless_peers,
                                   dev2530.check_measure_nth_value_over_ties], ids=lambda c: c.__name__)
def test_window_frames(rs_windows: SlayerQueryEngine, check: Callable[[SlayerQueryEngine], Any]) -> None:
    run_sync(check(rs_windows))


@pytest.mark.parametrize("check", dev2458.COMMON_CHECKS, ids=lambda c: c.__name__)
def test_distinct_and_percentiles(_rs_window_tables: None, rs_datasource: DatasourceConfig, tmp_path,
                                  check: Any) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    for model in dev2458.datasets(data_source=DS, explicit_sql=True):
        run_sync(storage.save_dataset(model))
    run_sync(dev2458.run_check(check, storage=storage))


@contextlib.contextmanager
def _own_schema(base: str, suffix: str, statements: list[str]) -> Generator[str]:
    """A schema beside the session's, seeded with ``statements`` and dropped after."""
    schema = f"{base}_{suffix}"
    conn = _plain_connection()
    try:
        _run(conn, [f"CREATE SCHEMA {schema}", f"SET search_path TO {schema}", *statements])
        yield schema
    finally:
        try:
            _run(conn, [f"DROP SCHEMA IF EXISTS {schema} CASCADE"])
        finally:
            conn.close()


def _matrix_engine(schema: str, datasets: list[SlayerDataset], base_dir: str) -> SlayerQueryEngine:
    storage = YAMLStorage(base_dir=base_dir)
    run_sync(storage.save_datasource(_datasource(schema)))
    for model in datasets:
        run_sync(storage.save_dataset(model))
    return SlayerQueryEngine(storage=storage)


@pytest.fixture(scope="module")
def rs_dates(rs_schema: str, tmp_path_factory: pytest.TempPathFactory) -> Iterator[SlayerQueryEngine]:
    statements = date_statements("redshift", today=datetime.now(timezone.utc).date())
    with _own_schema(rs_schema, "d", statements) as schema:
        engine = _matrix_engine(schema, date_datasets(data_source=DS), str(tmp_path_factory.mktemp("rs_dates")))
        try:
            yield engine
        finally:
            engine.close()
            engine_factory.invalidate_engine(_datasource(schema))


_DATE_CASES = matrix_cases()


@pytest.mark.parametrize("case", _DATE_CASES, ids=[c.case_id for c in _DATE_CASES])
def test_date_function_matrix(rs_dates: SlayerQueryEngine, case: DateCase) -> None:
    """Spec: queries/date-functions › Date functions agree across dialects."""
    assert_case(run_sync(rs_dates.execute(matrix_query(case))).data, case)


def test_date_function_scenarios(rs_dates: SlayerQueryEngine) -> None:
    run_sync(check_server_scenarios(rs_dates))


@pytest.fixture(scope="module")
def rs_window_matrix(rs_schema: str, tmp_path_factory: pytest.TempPathFactory) -> Iterator[SlayerQueryEngine]:
    with _own_schema(rs_schema, "w", window_statements("redshift")) as schema:
        engine = _matrix_engine(schema, list(window_datasets(data_source=DS)),
                                str(tmp_path_factory.mktemp("rs_windows")))
        try:
            yield engine
        finally:
            engine.close()
            engine_factory.invalidate_engine(_datasource(schema))


@pytest.mark.parametrize("case", WINDOW_CASES, ids=WINDOW_CASE_IDS)
def test_window_matrix(rs_window_matrix: SlayerQueryEngine, case: WindowCase) -> None:
    """Spec: queries/window-functions › The matrix."""
    run_sync(check_window_case(rs_window_matrix, case))


# ---------------------------------------------------------------------------
# Statement timeout (spec: database/execution › Redshift timeout is enforced)
# ---------------------------------------------------------------------------

_SLOW = ("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 50000000) "
         "SELECT COUNT(DISTINCT MD5(n::VARCHAR || RANDOM()::VARCHAR)) FROM r")  # RANDOM(): never result-cached
_PID = "SELECT pg_backend_pid() AS pid"


@pytest.mark.parametrize("driver", DRIVERS)
def test_the_timeout_aborts_and_the_connection_stays_usable(rs_schema: str, driver: str) -> None:
    rs_datasource = _datasource(rs_schema, form=driver, name=f"rs_timeout_{driver}")
    engine_factory.invalidate_engine(rs_datasource)
    sql_client = SlayerSQLClient(datasource=rs_datasource)
    try:
        before = sql_client.execute_sync(_PID, timeout_seconds=1).rows
        with pytest.raises(Exception) as raised:
            sql_client.execute_sync(_SLOW, timeout_seconds=1)
        after = sql_client.execute_sync(_PID, timeout_seconds=1).rows
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(rs_datasource)
    assert "cancel" in str(raised.value).lower(), raised.value
    assert after == before


@pytest.mark.parametrize("driver", DRIVERS)
def test_a_schema_lists_each_object_by_its_kind(rs_seed: Callable[[list[str]], None], rs_schema: str,
                                                driver: str) -> None:
    """Spec: database/client-contract › Schemas cross the client contract as locations."""
    rs_seed(["CREATE TABLE IF NOT EXISTS kinds_t (id INTEGER)",
             "CREATE OR REPLACE VIEW kinds_v AS SELECT id FROM kinds_t",
             "DROP MATERIALIZED VIEW IF EXISTS kinds_m", "CREATE MATERIALIZED VIEW kinds_m AS SELECT id FROM kinds_t"])
    ds = _datasource(rs_schema, form=driver, name=f"rs_kinds_{driver}")
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        objects = run_sync(sql_client.list_schema_objects(SchemaLocation(name=rs_schema)))
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)
    kinds = {kind: {str(n) for n in getattr(objects, kind)} & {"kinds_t", "kinds_v", "kinds_m"}
             for kind in ("tables", "views", "materialized_views")}
    assert kinds == {"tables": {"kinds_t"}, "views": {"kinds_v"}, "materialized_views": {"kinds_m"}}


@pytest.mark.parametrize("driver", DRIVERS)
def test_a_failed_statement_leaves_the_session_usable(rs_schema: str, driver: str) -> None:
    """A failure aborts no transaction and desyncs no prepared statement: later statements run on the session."""
    ds = _datasource(rs_schema, form=driver, name=f"rs_failed_{driver}")
    engine_factory.invalidate_engine(ds)
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        before = sql_client.execute_sync(_PID, timeout_seconds=5).rows
        with pytest.raises(Exception, match="(?i)division by zero"):
            sql_client.execute_sync("SELECT 1/0 AS x", timeout_seconds=5)
        after = [sql_client.execute_sync(_PID, timeout_seconds=5).rows,
                 sql_client.execute_sync("SELECT 2 AS y", timeout_seconds=5).rows,
                 sql_client.execute_sync("SELECT 3 AS z", timeout_seconds=5).rows]
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)
    assert after == [before, [{"y": 2}], [{"z": 3}]]


@pytest.mark.parametrize("driver", DRIVERS)
def test_a_changed_timeout_is_resent(rs_schema: str, driver: str) -> None:
    rs_datasource = _datasource(rs_schema, form=driver, name=f"rs_resent_{driver}")
    engine_factory.invalidate_engine(rs_datasource)
    sql_client = SlayerSQLClient(datasource=rs_datasource)
    setting = "SELECT current_setting('statement_timeout') AS t"
    try:
        values = [sql_client.execute_sync(setting, timeout_seconds=s).rows[0]["t"] for s in (60, 60, 120)]
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(rs_datasource)
    assert values == ["60000", "60000", "120000"]


# ---------------------------------------------------------------------------
# Read-only (spec: database/execution › Redshift refuses writes on both drivers)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("driver", DRIVERS)
def test_writes_fail_and_reads_work_on_every_driver(rs_schema: str, driver: str) -> None:
    ds = _datasource(rs_schema, form=driver, name=f"rs_ro_{driver}")
    engine_factory.invalidate_engine(ds)
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        engine = engine_factory.get_engine(ds)
        for _ in range(3):
            with engine.connect() as conn:
                assert conn.exec_driver_sql("SELECT COUNT(*) FROM regions").scalar() == 3
                assert conn.exec_driver_sql("SHOW default_transaction_read_only").scalar() == "on"
                with pytest.raises(sa_exc.DBAPIError, match="read-only"):
                    conn.exec_driver_sql("INSERT INTO regions VALUES (99, 'X')")
        columns = run_sync(sql_client.reflect_columns(TableLocation(name="regions")))
        assert {c.name for c in columns} == {"id", "name"}
        probe = client.render_type_probe(sqlglot.parse_one("SELECT id, name FROM regions", read="redshift"),
                                         dialect=RedshiftDialect())
        types = client.get_result_column_types_sync(probe, db_type="redshift", engine=engine)
        assert types["id"].type is DataType.INTEGER
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)


@pytest.fixture
def namesake_schema() -> Iterator[str]:
    """Another schema holding a ``regions`` of other columns, and a table only it has."""
    conn = _plain_connection()
    schema = f"slayer_namesake_{uuid.uuid4().hex[:12]}"
    try:
        _run(conn, [f"CREATE SCHEMA {schema}",
                    f"CREATE TABLE {schema}.regions (region_id INTEGER PRIMARY KEY, region_name VARCHAR(64))",
                    f"CREATE TABLE {schema}.only_there (x INTEGER)"])
        yield schema
    finally:
        try:
            _run(conn, [f"DROP SCHEMA IF EXISTS {schema} CASCADE"])
        finally:
            conn.close()


@pytest.mark.parametrize("form", FORMS)
def test_an_unqualified_table_is_read_in_the_datasources_schema(rs_schema: str, namesake_schema: str,
                                                                 form: str) -> None:
    del namesake_schema
    ds = _datasource(rs_schema, form=form, name=f"rs_namesake_{form}")
    engine_factory.invalidate_engine(ds)
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        columns = run_sync(sql_client.reflect_columns(TableLocation(name="regions")))
        keys = run_sync(sql_client.reflect_table_keys(TableLocation(name="regions")))
        objects = run_sync(sql_client.list_schema_objects(None))
        assert ([c.name for c in columns], keys.primary_key) == (["id", "name"], ["id"])
        assert "only_there" not in objects.tables
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)


def test_an_unqualified_table_resolves_through_the_search_path(rs_schema: str, namesake_schema: str) -> None:
    path = quote(f"-c search_path={rs_schema},{namesake_schema}", safe="")
    ds = DatasourceConfig(name="rs_path", type="redshift", connection_string=f"{_url('psycopg2')}?options={path}")
    engine_factory.invalidate_engine(ds)
    sql_client = SlayerSQLClient(datasource=ds)
    try:
        there = run_sync(sql_client.reflect_columns(TableLocation(name="only_there")))
        first = run_sync(sql_client.reflect_columns(TableLocation(name="regions")))
        assert ([c.name for c in there], [c.name for c in first]) == (["x"], ["id", "name"])
    finally:
        sql_client.close()
        engine_factory.invalidate_engine(ds)


def test_a_psycopg2_urls_own_options_are_kept(rs_schema: str) -> None:
    ds = DatasourceConfig(name="rs_opts", type="redshift",
                          connection_string=f"{_url('psycopg2')}?options=-c%20search_path%3D{rs_schema}")
    engine_factory.invalidate_engine(ds)
    try:
        with engine_factory.get_engine(ds).connect() as conn:
            assert rs_schema in conn.exec_driver_sql("SHOW search_path").scalar()
            assert conn.exec_driver_sql("SHOW default_transaction_read_only").scalar() == "on"
    finally:
        engine_factory.invalidate_engine(ds)


# ---------------------------------------------------------------------------
# A warm statement costs one request (spec: database/execution)
# ---------------------------------------------------------------------------


def _session_history(pid: int) -> list[str]:
    conn = _plain_connection()
    texts: list[str] = []
    try:
        for _ in range(30):
            texts = [t for (t,) in _fetch(conn, f"SELECT query_text FROM sys_query_history WHERE session_id = {pid} "
                                                "ORDER BY start_time")]
            if any(MARKERS[2] in t for t in texts):
                return texts
            time.sleep(1)
        return texts
    finally:
        conn.close()


@pytest.mark.parametrize("path", PATHS)
@pytest.mark.parametrize("driver", DRIVERS)
def test_warm_statement_costs_one_request(rs_schema: str, path: str, driver: str) -> None:
    ds = _datasource(rs_schema, form=driver, name=f"rs_one_{driver}")
    engine_factory.invalidate_engine(ds)
    try:
        rows = run_three(SlayerSQLClient(datasource=ds), path=path,
                         sql=lambda marker: f"SELECT pg_backend_pid() AS pid, '{marker}' AS m")
    finally:
        engine_factory.invalidate_engine(ds)
    assert len({r[0]["pid"] for r in rows}) == 1
    assert_one_request_each(_session_history(int(rows[0][0]["pid"])))


# ---------------------------------------------------------------------------
# Names: folding, reserved aliases, mixed-case keys, dotted schemas, name equality
# ---------------------------------------------------------------------------


def test_every_reserved_alias_is_quoted(rs_engine: sa.Engine) -> None:
    assert unquoted_alias_failures(
        dialect="redshift", words=keyword_universe(), table="regions", column="id",
        fails=sa_statement_fails(rs_engine), workers=cast(QueuePool, rs_engine.pool).size(),
    ) == []


@pytest.mark.parametrize("form", FORMS)
def test_mixed_case_names_keep_their_result_keys(rs_schema: str, form: str, tmp_path) -> None:
    """Decision 38: Redshift lower-cases quoted aliases; the keys stay exactly the dataset's names."""
    ds = _datasource(rs_schema, form=form, name=f"rs_mixed_{form}")
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(ds))
    run_sync(storage.save_dataset(SlayerDataset(name="Orders_Mixed", source="orders", data_source=ds.name, fields=[
        DatasetField(name="Status", expression="status", datatype=DataType.STRING),
        DatasetField(name="Qty", expression="quantity", datatype=DataType.INTEGER)])))
    try:
        response = run_sync(SlayerQueryEngine(storage=storage).execute(SlayerQuery.model_validate({
            "population": "Orders_Mixed", "dimensions": ["Orders_Mixed.Status"],
            "metrics": [{"metric": "sum(Orders_Mixed.Qty)", "alias": "Total_Qty"}]})))
    finally:
        engine_factory.invalidate_engine(ds)
    assert {tuple(sorted(r)) for r in response.data} == {("Orders_Mixed.Status", "Total_Qty")}
    assert sum(int(r["Total_Qty"]) for r in response.data) == _QUANTITY_TOTAL


_SUFFIX = uuid.uuid4().hex[:8]
_DOTTED_SEED = Seed(schema_name=f"sales.v1_{_SUFFIX}", prefix=f"d{_SUFFIX}_")


@pytest.fixture(scope="module")
def dotted_ds(rs_schema: str) -> Iterator[DatasourceConfig]:
    q, p = _DOTTED_SEED.quoted, _DOTTED_SEED.prefix
    conn = _plain_connection()
    try:
        _run(conn, [
            f"CREATE SCHEMA {q}",
            f"CREATE TABLE {q}.{p}customers (id INTEGER PRIMARY KEY, name VARCHAR(16))",
            f"CREATE TABLE {q}.{p}orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES "
            f"{q}.{p}customers(id), code VARCHAR(16) UNIQUE, amount INTEGER)",
            f"INSERT INTO {q}.{p}customers VALUES (1, 'a'), (2, 'b')",
            f"INSERT INTO {q}.{p}orders VALUES (1, 1, 'x', 10), (2, 2, 'y', 20)",
            f"COMMENT ON TABLE {q}.{p}orders IS '{TABLE_COMMENT}'",
            f"CREATE VIEW {q}.{p}orders_v AS SELECT * FROM {q}.{p}orders",
        ])
        yield _datasource(rs_schema, name="rs_dotted")
    finally:
        try:
            _run(conn, [f"DROP SCHEMA IF EXISTS {q} CASCADE"])
        finally:
            conn.close()


class TestRedshiftDottedSchema(DottedSchemaChecks):
    seed = _DOTTED_SEED

    async def test_all_schemas_ingests_it(self, dotted_ds: DatasourceConfig, tmp_path) -> None:
        """Spec: models/table-names › Every Tier-1 database that allows a dotted schema. Through the ingestion API,
        not the CLI's exit code: other schemas on the shared workgroup collide by name, which the scenario ignores."""
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_datasource(dotted_ds)
        async with sql_client(dotted_ds) as client:
            await ingest_datasource_idempotent(datasource=dotted_ds, storage=storage, client=client, all_schemas=True)
        dataset = await dotted_orders(storage, ds=dotted_ds, seed=_DOTTED_SEED)
        await check_answers_without_drift(storage, ds=dotted_ds, dataset=dataset)


_SHOP = f"shop_{_SUFFIX}"


@pytest.fixture(scope="module")
def shop_schema() -> Iterator[str]:
    """Created as ``"Shop_…"``; Redshift stores it lower-cased with case-sensitive identifiers off."""
    conn = _plain_connection()
    try:
        _run(conn, [f'CREATE SCHEMA "{_SHOP.capitalize()}"', f"CREATE TABLE {_SHOP}.orders (id INTEGER, amount INTEGER)",
                    f"INSERT INTO {_SHOP}.orders VALUES (1, 10)"])
        yield _SHOP
    finally:
        try:
            _run(conn, [f"DROP SCHEMA IF EXISTS {_SHOP} CASCADE"])
        finally:
            conn.close()


def test_a_quoted_request_in_another_case_finds_the_schema(shop_schema: str, rs_datasource: DatasourceConfig,
                                                            tmp_path) -> None:
    """Spec: models/table-names › A quoted request in another case on Redshift (setting off)."""
    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(rs_datasource))
    result = _ingest_idempotent(datasource=rs_datasource, storage=storage, schemas=[f'"{shop_schema.upper()}"'])
    assert not result.errors, result.errors
    dataset = run_sync(storage.get_dataset("orders", data_source=DS))
    assert dataset is not None
    assert dataset.source_table() == f"{shop_schema}.orders"

    async def _drift() -> list[Any]:
        sql = SlayerSQLClient(datasource=rs_datasource)
        try:
            return await validate_datasource(datasource=rs_datasource, datasets=[dataset], client=sql)
        finally:
            await sql.aclose()
            sql.close()

    assert run_sync(_drift()) == []


def test_with_case_sensitive_identifiers_the_request_finds_no_schema(shop_schema: str, rs_schema: str,
                                                                     tmp_path) -> None:
    ds = _datasource(rs_schema, name="rs_case_sensitive")
    engine_factory.invalidate_engine(ds)

    @event.listens_for(engine_factory.get_engine(ds), "connect")
    def _case_sensitive(dbapi_conn: Any, _rec: Any) -> None:
        cur = dbapi_conn.cursor()
        try:
            cur.execute("SET enable_case_sensitive_identifier TO true")
        finally:
            cur.close()

    storage = YAMLStorage(base_dir=str(tmp_path))
    run_sync(storage.save_datasource(ds))
    try:
        _ingest_idempotent(datasource=ds, storage=storage, schemas=[f'"{shop_schema.upper()}"'])
        assert run_sync(storage.get_dataset("orders", data_source=ds.name)) is None
    finally:
        engine_factory.invalidate_engine(ds)


# --------------------------------------------------------------------------- #
# Reflected nullability and enforced_not_null (models/fk-ingestion)
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def non_null_ds(rs_schema: str, rs_seed: Callable[[list[str]], None]) -> DatasourceConfig:
    rs_seed([non_null_ddl("nn_people")])
    return _datasource(rs_schema, name="rs_non_null")


class TestRedshiftNonNullIngestion(NonNullIngestionChecks):
    pass


@pytest.fixture(scope="module")
def rs_conditioned(rs_schema: str, tmp_path_factory: pytest.TempPathFactory) -> Iterator[SlayerQueryEngine]:
    with _own_schema(rs_schema, "pit", conditioned_statements("redshift")) as schema:
        engine = _matrix_engine(schema, conditioned_datasets(data_source=DS),
                                str(tmp_path_factory.mktemp("rs_conditioned")))
        try:
            yield engine
        finally:
            engine.close()
            engine_factory.invalidate_engine(_datasource(schema))


def test_conditioned_tiers(rs_conditioned: SlayerQueryEngine) -> None:
    """Spec: sql/conditioned-joins › Every Tier 1 database returns the same rows."""
    run_sync(check_tiers(rs_conditioned))


def test_a_joined_alias_hop_into_a_query_backed_dataset(rs_conditioned: SlayerQueryEngine) -> None:
    run_sync(check_query_backed_hop(rs_conditioned))


def test_conditioned_boundary_instant(rs_conditioned: SlayerQueryEngine) -> None:
    """Spec: sql/conditioned-joins › The boundary instant."""
    run_sync(check_boundary(rs_conditioned))


def test_conditioned_points(rs_conditioned: SlayerQueryEngine) -> None:
    run_sync(check_points(rs_conditioned))

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def rs_to_many(rs_schema: str, tmp_path_factory: pytest.TempPathFactory) -> Iterator[SlayerQueryEngine]:
    with _own_schema(rs_schema, "tm", to_many_statements("redshift")) as schema:
        engine = _matrix_engine(schema, to_many_datasets(data_source=DS), str(tmp_path_factory.mktemp("rs_to_many")))
        try:
            yield engine
        finally:
            engine.close()
            engine_factory.invalidate_engine(_datasource(schema))


@pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
def test_a_restriction_across_a_to_many_relationship(rs_to_many: SlayerQueryEngine, name: str) -> None:
    run_sync(run_scenario(rs_to_many, name))
