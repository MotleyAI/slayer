"""Spec: facade/bi-corpora › The Superset workflow runs against a live Superset."""

from __future__ import annotations

import contextlib
import datetime
import json
import re
import uuid
from collections.abc import Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pytest

from slayer.async_utils import run_sync
from slayer.core.models import SlayerDataset
from tests.integration._pg_serve_helpers import DEMO_DATASOURCE
from tests.integration.conftest_superset import SupersetClient, SupersetE2EEnv

pytestmark = [pytest.mark.superset_e2e, pytest.mark.integration]

CORPUS = Path(__file__).resolve().parents[1] / "facade" / "fixtures" / "superset_v6_1_corpus.jsonl"
SCHEMA = DEMO_DATASOURCE
SQL_LAB = "SELECT status, COUNT(*) FROM jaffle_shop.orders GROUP BY status"
VIRTUAL = ("SELECT o.id, o.status, o.order_total, o.ordered_at, c.name AS customer_name, c.loyalty_tier\n"
           "FROM jaffle_shop.orders AS o JOIN jaffle_shop.customers AS c ON o.customer_id = c.id")
ISO_INSTANT = re.compile(r"^\d{4}-\d{2}-\d{2}([ T]\d{2}:\d{2}:\d{2}(\.\d+)?)?$")


# --------------------------------------------------------------------------- #
# The chart set: the capture's REST payloads with fixed time ranges
# --------------------------------------------------------------------------- #
def _sum(column: str) -> dict[str, Any]:
    return _agg("SUM", column)


def _agg(function: str, column: str) -> dict[str, Any]:
    return {"expressionType": "SIMPLE", "column": {"column_name": column}, "aggregate": function,
            "label": f"{function}({column})"}


def _sql_metric(expression: str, label: str) -> dict[str, Any]:
    return {"expressionType": "SQL", "sqlExpression": expression, "label": label}


def _axis(column: str, grain: str) -> dict[str, Any]:
    return {"columnType": "BASE_AXIS", "sqlExpression": column, "label": column, "expressionType": "SQL",
            "timeGrain": grain}


RANGE = {"col": "ordered_at", "op": "TEMPORAL_RANGE", "val": "2000-01-01 : 2100-01-01"}
ORDERS, VIRTUAL_NAME = "orders", "orders_with_customers"
#: Chart → (dataset, query).
CHARTS: dict[str, tuple[str, dict[str, Any]]] = {
    "raw records": (ORDERS, {"columns": ["id", "status", "order_total"], "metrics": [],
                             "orderby": [["order_total", False]], "row_limit": 50}),
    "group by + sum + count": (ORDERS, {"columns": ["status"], "metrics": [_sum("order_total"), "count"],
                                        "orderby": [[_sum("order_total"), False]]}),
    **{f"time grain {grain}": (ORDERS, {"columns": [_axis("ordered_at", grain)], "metrics": [_sum("subtotal")],
                                        "filters": [RANGE], "orderby": [[_sum("subtotal"), False]]})
       for grain in ("P1D", "P1W", "P1M", "P3M", "P1Y")},
    "timeseries + series limit": (ORDERS, {
        "columns": [_axis("ordered_at", "P1M"), "store_id"], "metrics": [_sum("order_total")], "filters": [RANGE],
        "series_columns": ["store_id"], "series_limit": 3, "series_limit_metric": _sum("order_total"),
        "orderby": [[_sum("order_total"), False]]}),
    "filters": (ORDERS, {"columns": ["status"], "metrics": ["count"], "filters": [
        {"col": "status", "op": "IN", "val": ["completed", "placed"]}, {"col": "store_id", "op": "NOT IN", "val": ["x"]},
        {"col": "order_total", "op": ">", "val": 1}, {"col": "status", "op": "LIKE", "val": "%e%"},
        {"col": "customer_id", "op": "IS NOT NULL"}, RANGE]}),
    "custom where + having": (ORDERS, {"columns": ["store_id"], "metrics": [_sum("order_total")],
                                       "extras": {"where": "status <> 'returned'", "having": "SUM(order_total) > 10"}}),
    "adhoc sql metrics": (ORDERS, {"columns": ["store_id"], "metrics": [
        _sql_metric("SUM(CASE WHEN status = 'completed' THEN order_total ELSE 0 END)", "completed_total"),
        _sql_metric("COUNT(DISTINCT customer_id)", "customers"), _agg("AVG", "subtotal"), _agg("MAX", "tax_paid"),
        _agg("COUNT_DISTINCT", "customer_id")]}),
    "measure column aggregated": (ORDERS, {"columns": ["store_id"],
                                           "metrics": [_sum("total_revenue"), _agg("MAX", "order_count")]}),
    "measure column raw": (ORDERS, {"columns": ["store_id", "total_revenue"], "metrics": [], "row_limit": 20}),
    "big number + trendline": (ORDERS, {"columns": [_axis("ordered_at", "P1M")], "metrics": [_sum("order_total")],
                                        "filters": [RANGE], "is_timeseries": False}),
    "metric-only total": (ORDERS, {"columns": [], "metrics": [_sum("order_total"), "count"]}),
    "sort by metric not selected": (ORDERS, {"columns": ["status"], "metrics": ["count"],
                                             "orderby": [[_sum("subtotal"), True]]}),
    "virtual: group": (VIRTUAL_NAME, {"columns": ["loyalty_tier"], "metrics": [_sum("order_total")]}),
    "virtual: time": (VIRTUAL_NAME, {"columns": [_axis("ordered_at", "P1M"), "loyalty_tier"], "metrics": ["count"],
                                     "series_columns": ["loyalty_tier"], "series_limit": 2,
                                     "filters": [{"col": "ordered_at", "op": "TEMPORAL_RANGE", "val": "No filter"}]}),
}


# --------------------------------------------------------------------------- #
# Oracles
# --------------------------------------------------------------------------- #
def corpus() -> dict[str, dict[str, Any]]:
    """The Superset corpus entries by statement text."""
    entries = [json.loads(line) for line in CORPUS.read_text(encoding="utf-8").splitlines() if line.strip()]
    return {entry["sql"]: entry for entry in entries}


def direct_rows(env: SupersetE2EEnv, sql: str) -> list[tuple[Any, ...]]:
    """``sql`` run directly on (a copy of) the demo database, its tables under the schema they are served in."""
    with contextlib.closing(duckdb.connect()) as connection:
        connection.execute(f"ATTACH '{env.oracle_db}' AS {SCHEMA} (READ_ONLY)")
        return [tuple(row) for row in connection.execute(sql).fetchall()]


def expected_rows(env: SupersetE2EEnv, entry: dict[str, Any]) -> list[tuple[Any, ...]]:
    if entry["oracle"] == "differential":
        return direct_rows(env, entry["sql"])
    assert entry["oracle"] == "pinned", entry
    return [tuple(row) for row in entry["rows"]]


def _epoch_ms(value: datetime.date) -> int:
    instant = value if isinstance(value, datetime.datetime) else datetime.datetime.combine(value, datetime.time())
    return int(instant.replace(tzinfo=datetime.UTC).timestamp() * 1000)


def normal(value: Any) -> Any:
    """One spelling for a value whether it came from Superset's JSON, a pin or DuckDB."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, datetime.date):
        return _epoch_ms(value)
    if isinstance(value, (int, float, Decimal)):
        return round(float(value), 4)
    if isinstance(value, str) and ISO_INSTANT.match(value):
        return _epoch_ms(datetime.datetime.fromisoformat(value))
    return value


def normal_rows(rows: Sequence[Sequence[Any]]) -> list[tuple[Any, ...]]:
    return sorted((tuple(normal(v) for v in row) for row in rows), key=repr)


def _pg_columns(env: SupersetE2EEnv) -> dict[str, list[tuple[str, str]]]:
    """Each served relation's (column, Postgres type), in order."""
    with psycopg.connect(host="127.0.0.1", port=env.pg_port, user="tester", password=env.pg_password,
                         dbname=DEMO_DATASOURCE, autocommit=True) as connection:
        rows = connection.execute(
            "SELECT table_name, column_name, data_type FROM information_schema.columns "
            f"WHERE table_schema = '{SCHEMA}' ORDER BY table_name, ordinal_position").fetchall()
    columns: dict[str, list[tuple[str, str]]] = {}
    for table, column, data_type in rows:
        columns.setdefault(table, []).append((column, data_type))
    return columns


def _reflected_as(superset_type: str | None, pg_type: str) -> bool:
    """SQLAlchemy reflected the Postgres type (``double precision`` → ``DOUBLE PRECISION``, …)."""
    return bool(superset_type) and superset_type.upper().startswith(pg_type.split()[0].upper())


# --------------------------------------------------------------------------- #
# Fixtures: the database, then the datasets
# --------------------------------------------------------------------------- #
def _connection_body(env: SupersetE2EEnv) -> dict[str, Any]:
    return {"database_name": "slayer", "sqlalchemy_uri": env.sqlalchemy_uri}


@pytest.fixture(scope="module")
def client(superset_e2e_env: SupersetE2EEnv) -> SupersetClient:
    return superset_e2e_env.client


@pytest.fixture(scope="module")
def db_id(superset_e2e_env: SupersetE2EEnv, client: SupersetClient) -> int:
    body = client.ok("POST", "/api/v1/database/", json={
        **_connection_body(superset_e2e_env), "expose_in_sqllab": True, "allow_run_async": False})
    return int(body["id"])


class Created:
    """Dataset name → (POST status, dataset id)."""

    def __init__(self, client: SupersetClient, db_id: int) -> None:
        listed = client.ok("GET", f"/api/v1/database/{db_id}/tables/?q=(schema_name:{SCHEMA})")
        self.tables = sorted(t["value"] for t in listed["result"])
        self.status: dict[str, int] = {}
        self.ids: dict[str, int] = {}
        for name in self.tables:
            response = client.call("POST", "/api/v1/dataset/", json={"database": db_id, "schema": SCHEMA,
                                                                      "table_name": name})
            self.status[name] = response.status_code
            if response.ok:
                self.ids[name] = int(response.json()["id"])
        response = client.call("POST", "/api/v1/dataset/", json={"database": db_id, "schema": SCHEMA,
                                                                  "table_name": VIRTUAL_NAME, "sql": VIRTUAL})
        self.status[VIRTUAL_NAME] = response.status_code
        if response.ok:
            self.ids[VIRTUAL_NAME] = int(response.json()["id"])


@pytest.fixture(scope="module")
def created(client: SupersetClient, db_id: int) -> Created:
    return Created(client, db_id)


def _stored_datasets(env: SupersetE2EEnv) -> dict[str, SlayerDataset]:
    stored: dict[str, SlayerDataset] = {}
    for name in run_sync(env.storage.list_datasets(data_source=DEMO_DATASOURCE)):
        dataset = run_sync(env.storage.get_dataset(name, data_source=DEMO_DATASOURCE))
        assert dataset is not None
        stored[dataset.name] = dataset
    return stored


# --------------------------------------------------------------------------- #
# Tests, in workflow order
# --------------------------------------------------------------------------- #
def test_the_connection_test_passes(superset_e2e_env: SupersetE2EEnv, client: SupersetClient) -> None:
    response = client.call("POST", "/api/v1/database/test_connection/", json=_connection_body(superset_e2e_env))
    assert response.status_code == 200, response.text[:2000]


def test_every_jaffle_dataset_is_created(superset_e2e_env: SupersetE2EEnv, created: Created) -> None:
    assert set(created.tables) == set(_stored_datasets(superset_e2e_env))
    assert created.status == {name: 201 for name in [*created.tables, VIRTUAL_NAME]}


def test_each_dataset_carries_its_columns_under_their_postgres_types(
        superset_e2e_env: SupersetE2EEnv, client: SupersetClient, created: Created) -> None:
    served = _pg_columns(superset_e2e_env)
    for name in created.tables:
        body = client.ok("GET", f"/api/v1/dataset/{created.ids[name]}")
        got = {c["column_name"]: c.get("type") for c in body["result"]["columns"]}
        assert set(got) == {column for column, _ in served[name]}, name
        wrong = {column: (got[column], pg_type) for column, pg_type in served[name]
                 if not _reflected_as(got[column], pg_type)}
        assert not wrong, f"{name}: {wrong}"


def test_each_table_carries_its_primary_and_foreign_keys(
        superset_e2e_env: SupersetE2EEnv, client: SupersetClient, db_id: int, created: Created) -> None:
    stored = _stored_datasets(superset_e2e_env)
    keys: dict[str, list[str]] = {}
    foreign: dict[str, list[tuple[tuple[str, ...], str, tuple[str, ...]]]] = {}
    for name in created.tables:
        meta = client.ok("GET", f"/api/v1/database/{db_id}/table_metadata/?name={name}&schema={SCHEMA}")
        keys[name] = list((meta.get("primaryKey") or {}).get("constrained_columns") or [])
        foreign[name] = [(tuple(fk["constrained_columns"]), fk["referred_table"], tuple(fk["referred_columns"]))
                         for fk in meta.get("foreignKeys") or []]
    assert keys == {name: [f.name for f in stored[name].fields if f.primary_key] for name in created.tables}
    assert (("customer_id",), "customers", ("id",)) in foreign["orders"]
    for name, references in foreign.items():
        for _, target, columns in references:
            assert list(columns) == keys[target], f"{name} → {target} references no primary key"


def _chart(client: SupersetClient, dataset_id: int, query: dict[str, Any]) -> list[tuple[Any, ...]]:
    body = client.ok("POST", "/api/v1/chart/data", json={
        "datasource": {"id": dataset_id, "type": "table"},
        "queries": [{"row_limit": 1000, "filters": [], "extras": {"having": "", "where": ""}, **query}],
        "result_format": "json", "result_type": "full", "force": True})
    result = body["result"][0]
    return [tuple(row[c] for c in result["colnames"]) for row in result["data"]]


@pytest.mark.parametrize("chart", list(CHARTS))
def test_a_chart_returns_its_pinned_rows(superset_e2e_env: SupersetE2EEnv, client: SupersetClient,
                                         created: Created, chart: str) -> None:
    dataset, query = CHARTS[chart]
    entries = corpus()
    seen = len(superset_e2e_env.statements.texts)
    rows = _chart(client, created.ids[dataset], query)
    received = superset_e2e_env.statements.texts[seen:]
    sent = [s for s in received if entries.get(s, {}).get("class") == "data"]
    assert sent, f"no captured data statement among {received}"
    assert normal_rows(rows) == normal_rows(expected_rows(superset_e2e_env, entries[sent[-1]]))


def test_filter_values(superset_e2e_env: SupersetE2EEnv, client: SupersetClient, created: Created) -> None:
    body = client.ok("GET", f"/api/v1/datasource/table/{created.ids[ORDERS]}/column/status/values/")
    want = {status for (status,) in direct_rows(superset_e2e_env, "SELECT DISTINCT status FROM jaffle_shop.orders")}
    assert set(body["result"]) == want


def test_sql_lab_runs_a_statement(superset_e2e_env: SupersetE2EEnv, client: SupersetClient, db_id: int) -> None:
    body = client.ok("POST", "/api/v1/sqllab/execute/", json={
        "database_id": db_id, "sql": SQL_LAB, "schema": SCHEMA, "runAsync": False, "queryLimit": 100,
        "client_id": uuid.uuid4().hex[:10]})
    assert body["status"] == "success", body
    names = [c["column_name"] for c in body["columns"]]
    assert normal_rows([tuple(row[n] for n in names) for row in body["data"]]) == normal_rows(
        direct_rows(superset_e2e_env, SQL_LAB))
