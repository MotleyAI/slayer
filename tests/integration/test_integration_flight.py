"""Live integration tests for the Flight SQL facade via JayDeBeAPI.

Drives the production Flight SQL server through the upstream Apache
``flight-sql-jdbc-driver`` JAR — the client a Power BI / Sigma / Looker
deployment uses in production. Skipped automatically when Java isn't on
PATH or the JAR can't be downloaded.

Covers introspection, the four probe queries, dataset selects
(prepared-statement path), bound parameters, time grain, cross-dataset
fields, ``SELECT *``, DML rejection, bearer-token auth, and an
N=10 concurrent ``executeQuery`` smoke test.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import threading
from pathlib import Path
from typing import Any
from collections.abc import Callable

import pytest

from slayer.core.models import SlayerDataset
from tests.facade._bi_corpus import DATASOURCE, ForeignKey, foreign_keys
from tests.integration._demo_build import prepare_demo_storage


pytestmark = pytest.mark.integration

ORDERS_FIELDS = ["id", "customer_id", "ordered_at", "store_id", "subtotal", "tax_paid", "order_total", "status",
                 "item_skus"]
ORDERS_MEASURES = ["total_revenue", "net_sales", "tax_collected", "order_count", "unique_customers",
                   "avg_order_value", "effective_tax_rate", "sales_weighted_aov"]


def _exec_query_to_rows(jconn, sql: str):
    """Run ``executeQuery`` and return ``(columns, rows)`` via JDBC."""
    stmt = jconn.createStatement()
    try:
        rs = stmt.executeQuery(sql)
        try:
            md = rs.getMetaData()
            n = md.getColumnCount()
            columns = [str(md.getColumnLabel(i + 1)) for i in range(n)]
            rows = []
            while rs.next():
                rows.append([rs.getObject(i + 1) for i in range(n)])
            return columns, rows
        finally:
            rs.close()
    finally:
        stmt.close()


def _drain_count(rs) -> int:
    """Count rows in a JDBC ResultSet and close it."""
    try:
        n = 0
        while rs.next():
            n += 1
        return n
    finally:
        rs.close()


def _columns_of(rs) -> list[str]:
    """Return the column labels of a JDBC ResultSet's metadata."""
    md = rs.getMetaData()
    return [str(md.getColumnLabel(i + 1)) for i in range(md.getColumnCount())]


# ----- DatabaseMetaData introspection ----------------------------------------


def test_get_catalogs(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port = flight_demo_server
    url = flight_jdbc_url(host=host, port=port)
    conn = jaydebeapi_connect(url)
    try:
        meta = conn.jconn.getMetaData()
        rs = meta.getCatalogs()
        cols = _columns_of(rs)
        catalogs = []
        while rs.next():
            catalogs.append(str(rs.getObject(1)))
        rs.close()
        assert "catalog_name" in [c.lower() for c in cols] or "table_cat" in [c.lower() for c in cols]
        assert "slayer" in catalogs
    finally:
        conn.close()


def test_get_schemas_and_tables(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        meta = conn.jconn.getMetaData()
        # schemas
        rs = meta.getSchemas()
        schemas = []
        while rs.next():
            schemas.append(str(rs.getObject(1)))
        rs.close()
        assert "jaffle_shop" in schemas

        # tables — orders should be there
        rs = meta.getTables(None, None, "%", None)
        tables = []
        while rs.next():
            tables.append((str(rs.getObject(2)), str(rs.getObject(3))))
        rs.close()
        assert ("jaffle_shop", "orders") in tables
        assert ("jaffle_shop", "customers") in tables
    finally:
        conn.close()


def test_get_primary_keys_lists_the_declared_key(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    """``getPrimaryKeys`` of ``orders``: its declared key ``id``."""
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        meta = conn.jconn.getMetaData()
        rs = meta.getPrimaryKeys(None, None, "orders")
        rows = []
        try:
            while rs.next():
                rows.append((str(rs.getObject(2)), str(rs.getObject(3)), str(rs.getObject(4)),
                             int(str(rs.getObject(5))), str(rs.getObject(6))))
        finally:
            rs.close()
        assert rows == [("jaffle_shop", "orders", "id", 1, "orders_pkey")]
    finally:
        conn.close()


def _key_columns(rs) -> set[tuple[str, str, str, str]]:
    """``(PKTABLE_NAME, PKCOLUMN_NAME, FKTABLE_NAME, FKCOLUMN_NAME)`` of each key row; closes ``rs``."""
    try:
        found = set()
        while rs.next():
            found.add((str(rs.getObject(3)), str(rs.getObject(4)), str(rs.getObject(7)), str(rs.getObject(8))))
        return found
    finally:
        rs.close()


def _demo_foreign_keys(base: Path, prebuilt_duckdb: str) -> list[ForeignKey]:
    _, storage = prepare_demo_storage(base_dir=str(base), prebuilt_duckdb=prebuilt_duckdb)

    async def stored() -> dict[str, SlayerDataset]:
        found = {}
        for name in await storage.list_datasets():
            held = await storage.get_dataset(name)
            if held is not None and held.data_source == DATASOURCE:
                found[held.name] = held
        return found

    return foreign_keys(asyncio.run(stored()))


def test_get_keys_and_cross_reference(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
    shared_demo_duckdb: str,
    tmp_path: Path,
) -> None:
    exported = {(fk.target, pk, fk.table, column) for fk in _demo_foreign_keys(tmp_path, shared_demo_duckdb)
                if fk.target == "orders" for pk, column in zip(fk.target_columns, fk.columns)}
    by_customer = ("customers", "id", "orders", "customer_id")
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        meta = conn.jconn.getMetaData()
        assert _key_columns(meta.getExportedKeys(None, None, "orders")) == exported
        assert by_customer in _key_columns(meta.getImportedKeys(None, None, "orders"))
        assert _key_columns(meta.getCrossReference(None, None, "customers", None, None, "orders")) == {by_customer}
        assert _drain_count(
            meta.getCrossReference(None, None, "orders", None, None, "customers")
        ) == 0
    finally:
        conn.close()


def test_get_type_info_returns_jdbc_shape(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    """Our 2-column ``CommandGetXdbcTypeInfo`` response is reshaped by the
    Apache JDBC driver into the 18-column JDBC ``getTypeInfo`` envelope; we
    only assert the result set has the expected JDBC column metadata.

    Populating the full row content is a Phase 2 issue — Phase 1 marks
    ``getTypeInfo`` as stubbed.
    """
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        meta = conn.jconn.getMetaData()
        rs = meta.getTypeInfo()
        cols = _columns_of(rs)
        rs.close()
        assert "TYPE_NAME" in cols
        assert "DATA_TYPE" in cols
    finally:
        conn.close()


# ----- INFORMATION_SCHEMA + dataset SELECTs ----------------------------------


def test_select_information_schema_columns_marks_measures(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        cols, rows = _exec_query_to_rows(
            conn.jconn, "SELECT * FROM INFORMATION_SCHEMA.COLUMNS"
        )
        lower = [c.lower() for c in cols]
        kinds = {
            str(r[lower.index("column_name")]): str(r[lower.index("column_kind")])
            for r in rows
            if (str(r[lower.index("table_schema")]), str(r[lower.index("table_name")])) == ("jaffle_shop", "orders")
        }
        assert [c for c, kind in kinds.items() if kind == "FIELD"] == ORDERS_FIELDS
        assert kinds["order_count"] == "MEASURE"
    finally:
        conn.close()


@pytest.mark.parametrize("relation", ["METRICS", "DIMENSIONS"])
def test_the_metric_and_dimension_registries_are_gone(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
    relation: str,
) -> None:
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        with pytest.raises(Exception) as excinfo:
            _exec_query_to_rows(conn.jconn, f"SELECT * FROM INFORMATION_SCHEMA.{relation}")
        assert relation.lower() in str(excinfo.value).lower()
    finally:
        conn.close()


def test_select_a_measure_via_prepared_statement(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    """The Apache JDBC driver routes every executeQuery through the prepared-statement triplet."""
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        cols, rows = _exec_query_to_rows(conn.jconn, "SELECT order_count FROM orders")
        assert cols == ["order_count"]
        assert len(rows) == 1
        assert int(rows[0][0]) > 0
    finally:
        conn.close()


def test_a_bound_parameter_via_prepared_statement(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        _cols, sample = _exec_query_to_rows(conn.jconn, "SELECT id FROM orders LIMIT 1")
        stmt = conn.jconn.prepareStatement("SELECT COUNT(*) AS n FROM orders WHERE id = ?")
        try:
            counts = []
            for value in (str(sample[0][0]), "no' OR '1'='1"):
                stmt.setString(1, value)
                rs = stmt.executeQuery()
                try:
                    assert rs.next()
                    counts.append(int(rs.getObject(1)))
                finally:
                    rs.close()
            assert counts == [1, 0]
        finally:
            stmt.close()
    finally:
        conn.close()


def _recent_window() -> tuple[str, str]:
    """The current month and the eleven before it: the demo's dates end today."""
    today = dt.date.today()
    months = today.year * 12 + today.month - 1 - 11
    return dt.date(months // 12, months % 12 + 1, 1).isoformat(), today.isoformat()


def test_time_grain_select(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port = flight_demo_server
    start, end = _recent_window()
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        cols, rows = _exec_query_to_rows(
            conn.jconn,
            "SELECT DATE_TRUNC('month', ordered_at) AS m, order_count FROM orders "
            f"WHERE ordered_at BETWEEN '{start}' AND '{end}' "
            "ORDER BY m",
        )
        assert cols == ["m", "order_count"]
        assert 1 <= len(rows) <= 12
        # Each bucket should have a positive count.
        for row in rows:
            assert int(row[1]) > 0
    finally:
        conn.close()


def test_cross_model_dim_select(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    """`customers.name` reads the customer's name through the relationship path."""
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        cols, rows = _exec_query_to_rows(
            conn.jconn, "SELECT customers.name, order_count FROM orders"
        )
        assert cols == ["name", "order_count"]
        assert len(rows) > 0
        # Every row carries a non-empty customer name + a positive count.
        for row in rows[:5]:
            assert row[0] is not None
            assert int(row[1]) > 0
    finally:
        conn.close()


# ----- error paths -----------------------------------------------------------


def test_select_star_returns_the_fields(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        cols, rows = _exec_query_to_rows(conn.jconn, "SELECT * FROM orders LIMIT 1")
        assert cols == [*ORDERS_FIELDS, *ORDERS_MEASURES]
        assert len(rows) == 1
    finally:
        conn.close()


def test_dml_rejected(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        with pytest.raises(Exception) as excinfo:
            _exec_query_to_rows(conn.jconn, "INSERT INTO orders VALUES (1)")
        assert "read-only" in str(excinfo.value).lower()
    finally:
        conn.close()


# ----- probe queries ---------------------------------------------------------


@pytest.mark.parametrize(
    "probe_sql",
    [
        "SELECT 1",
        "SELECT NULL WHERE 1=0",
        "SELECT version()",
        "SELECT current_database()",
    ],
)
def test_probe_queries(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
    probe_sql: str,
) -> None:
    """Each of the four whitelisted probes returns a canned result."""
    host, port = flight_demo_server
    conn = jaydebeapi_connect(flight_jdbc_url(host=host, port=port))
    try:
        cols, rows = _exec_query_to_rows(conn.jconn, probe_sql)
        assert len(cols) >= 1
        if "WHERE 1=0" in probe_sql:
            assert rows == []
        else:
            assert len(rows) == 1
    finally:
        conn.close()


# ----- auth ------------------------------------------------------------------


# JDBC-driver bearer-token auth (URL ``token=X``) requires a server-side
# ``do_handshake`` handler that issues a bearer token: the Apache JDBC
# driver always initiates a handshake before its first real RPC. Our
# current ``BearerTokenMiddlewareFactory`` does header-based validation
# only — sufficient for the pyarrow.flight client (covered in
# ``test_integration_flight_pyarrow_client.py``) but not for JDBC.
# Implementing the handshake handler is a Phase 2 follow-up; the JDBC
# auth surface is xfail-strict until that lands so a future implementation
# flips this to PASSED automatically.


@pytest.mark.xfail(
    strict=True,
    reason=(
        "JDBC token= auth requires server-side do_handshake (Phase 2); "
        "current header-validation middleware is bypassed by the Apache "
        "driver's pre-RPC handshake call. See test file header."
    ),
)
def test_auth_positive(
    flight_demo_server_with_token: tuple[str, int, str],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    host, port, token = flight_demo_server_with_token
    url = flight_jdbc_url(host=host, port=port, token=token)
    conn = jaydebeapi_connect(url)
    try:
        meta = conn.jconn.getMetaData()
        rs = meta.getCatalogs()
        catalogs = []
        while rs.next():
            catalogs.append(str(rs.getObject(1)))
        rs.close()
        assert "slayer" in catalogs
    finally:
        conn.close()


def test_auth_negative_wrong_token(
    flight_demo_server_with_token: tuple[str, int, str],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    """A wrong (or missing) token surfaces as a Flight UNAUTHENTICATED /
    UNIMPLEMENTED error from the JDBC driver, irrespective of the
    Phase 2 handshake gap."""
    host, port, _token = flight_demo_server_with_token
    url = flight_jdbc_url(host=host, port=port, token="wrong")

    def _connect_and_query() -> None:
        # The driver may raise on connect or on the first introspection RPC.
        conn = jaydebeapi_connect(url)
        try:
            _exec_query_to_rows(conn.jconn, "SELECT 1")
        finally:
            conn.close()

    with pytest.raises(Exception) as excinfo:
        _connect_and_query()
    msg = str(excinfo.value).lower()
    assert (
        "unauthenticated" in msg
        or "unimplemented" in msg
        or "bearer" in msg
        or "auth" in msg
        or "invalid" in msg
    )


# ----- concurrency -----------------------------------------------------------


def test_n10_concurrent_executequery(
    flight_demo_server: tuple[str, int],
    flight_jdbc_url: Callable[..., str],
    jaydebeapi_connect: Callable[..., Any],
) -> None:
    """Ten threads issue the same SELECT concurrently; results must agree."""
    host, port = flight_demo_server
    url = flight_jdbc_url(host=host, port=port)

    results: list[int] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker() -> None:
        try:
            conn = jaydebeapi_connect(url)
            try:
                _cols, rows = _exec_query_to_rows(
                    conn.jconn, "SELECT order_count FROM orders"
                )
                with lock:
                    results.append(int(rows[0][0]))
            finally:
                conn.close()
        except BaseException as exc:  # noqa: BLE001 — capture for assert  # NOSONAR(S5754) — capture threading errors for assert
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert not errors, f"concurrent workers raised: {errors!r}"
    assert len(results) == 10
    assert len(set(results)) == 1, f"results disagreed across threads: {results!r}"
    assert results[0] > 0
