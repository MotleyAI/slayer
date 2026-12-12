"""Live integration tests for the Flight SQL facade via pyarrow.flight.

Java-free integration suite: drives the production Flight SQL server
through pyarrow's native Flight client (gRPC over Python). Always runs
in CI since there is no JDK requirement.

Covers the same surface as the JayDeBeAPI tests in
``test_integration_flight.py``, but using a direct gRPC client:
catalog commands, prepared-statement round-trips with bound parameters,
probe queries, measure and field SELECTs, and bearer-token auth (which
works here because the pyarrow client honours ``Authorization`` headers
without a server-side handshake handler — see the JDBC suite's xfail note).
"""

from __future__ import annotations

import datetime as dt
import threading

import pyarrow as pa
import pyarrow.flight as fl
import pytest
from google.protobuf.any_pb2 import Any as PbAny

from slayer.flight import _flight_sql_pb2 as fsql_pb
from tests._wire_fixtures import REMARKS_KEY, TYPE_NAME_KEY, Prepared, field_metadata, flight_tables

ORDERS_FIELDS = ["id", "customer_id", "ordered_at", "store_id", "subtotal", "tax_paid", "order_total", "status",
                 "item_skus"]
ORDERS_MEASURES = ["total_revenue", "net_sales", "tax_collected", "order_count", "unique_customers",
                   "avg_order_value", "effective_tax_rate", "sales_weighted_aov"]


_TYPE_URL_PREFIX = "type.googleapis.com/arrow.flight.protocol.sql."


def _pack_command(msg, suffix: str) -> bytes:
    """Wrap a Flight SQL command in an ``Any`` for ``FlightDescriptor.cmd``."""
    any_msg = PbAny()
    any_msg.type_url = f"{_TYPE_URL_PREFIX}{suffix}"
    any_msg.value = msg.SerializeToString()
    return any_msg.SerializeToString()


def _descriptor_for(msg, suffix: str) -> fl.FlightDescriptor:
    return fl.FlightDescriptor.for_command(_pack_command(msg, suffix))


def _client(*, host: str, port: int) -> fl.FlightClient:
    """Construct a pyarrow Flight client. Auth is per-RPC via ``_bearer_options``."""
    return fl.FlightClient(f"grpc://{host}:{port}")


def _bearer_options(token: str | None) -> fl.FlightCallOptions:
    """Build call-options that carry an ``Authorization: Bearer X`` header.

    Our middleware validates this on every RPC, so we set it per call rather
    than via a one-shot handshake handler.
    """
    headers: list[tuple[bytes, bytes]] = []
    if token is not None:
        headers.append((b"authorization", f"Bearer {token}".encode("utf-8")))
    return fl.FlightCallOptions(headers=headers)


# ----- catalog commands ------------------------------------------------------


def test_get_catalogs(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(
        fsql_pb.CommandGetCatalogs(), "CommandGetCatalogs",
    )
    info = client.get_flight_info(descriptor)
    table = client.do_get(info.endpoints[0].ticket).read_all()
    rows = table.to_pylist()
    assert any(r["catalog_name"] == "slayer" for r in rows)


def test_get_db_schemas(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(
        fsql_pb.CommandGetDbSchemas(), "CommandGetDbSchemas",
    )
    info = client.get_flight_info(descriptor)
    table = client.do_get(info.endpoints[0].ticket).read_all()
    names = {r["db_schema_name"] for r in table.to_pylist()}
    assert "jaffle_shop" in names


def test_get_tables(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(fsql_pb.CommandGetTables(), "CommandGetTables")
    info = client.get_flight_info(descriptor)
    table = client.do_get(info.endpoints[0].ticket).read_all()
    rows = table.to_pylist()
    pairs = {(r["db_schema_name"], r["table_name"]) for r in rows}
    assert ("jaffle_shop", "orders") in pairs
    assert ("jaffle_shop", "customers") in pairs


def test_get_tables_schema_marks_measures(flight_demo_server: tuple[str, int]) -> None:
    _host, port = flight_demo_server
    schema = flight_tables(port)[("jaffle_shop", "orders")]
    assert schema.names[: len(ORDERS_FIELDS)] == ORDERS_FIELDS
    count, customer = schema.field("order_count"), schema.field("customer_id")
    assert pa.types.is_integer(count.type)
    assert (field_metadata(count, TYPE_NAME_KEY) or "").endswith(" MEASURE")
    assert not (field_metadata(customer, TYPE_NAME_KEY) or "").endswith(" MEASURE")
    assert field_metadata(count, REMARKS_KEY)


def test_get_table_types(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(
        fsql_pb.CommandGetTableTypes(), "CommandGetTableTypes",
    )
    info = client.get_flight_info(descriptor)
    table = client.do_get(info.endpoints[0].ticket).read_all()
    rows = {r["table_type"] for r in table.to_pylist()}
    assert {"TABLE", "VIEW"} <= rows


def test_get_primary_keys_lists_the_declared_key(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    cmd = fsql_pb.CommandGetPrimaryKeys()
    cmd.table = "orders"
    descriptor = _descriptor_for(cmd, "CommandGetPrimaryKeys")
    info = client.get_flight_info(descriptor)
    table = client.do_get(info.endpoints[0].ticket).read_all()
    rows = [(r["db_schema_name"], r["table_name"], r["column_name"], r["key_sequence"], r["key_name"])
            for r in table.to_pylist()]
    assert rows == [("jaffle_shop", "orders", "id", 1, "orders_pkey")]


def test_get_sql_info(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(fsql_pb.CommandGetSqlInfo(), "CommandGetSqlInfo")
    info = client.get_flight_info(descriptor)
    table = client.do_get(info.endpoints[0].ticket).read_all()
    rows = table.to_pylist()
    info_by_id = {r["info_name"]: r["value"] for r in rows}
    assert info_by_id[int(fsql_pb.SqlInfo.FLIGHT_SQL_SERVER_NAME)] == "SLayer"


# ----- prepared-statement round-trips ----------------------------------------


def _create_prepared(client: fl.FlightClient, sql: str, *, token: str | None = None):
    """Helper: issue ``CreatePreparedStatement`` and parse the Any-wrapped result."""
    req = fsql_pb.ActionCreatePreparedStatementRequest()
    req.query = sql
    action = fl.Action("CreatePreparedStatement", req.SerializeToString())
    results = list(client.do_action(action, options=_bearer_options(token)))
    assert len(results) == 1
    any_msg = PbAny()
    any_msg.ParseFromString(results[0].body.to_pybytes())
    assert any_msg.type_url.endswith("ActionCreatePreparedStatementResult"), (
        f"unexpected response type_url: {any_msg.type_url!r}"
    )
    resp = fsql_pb.ActionCreatePreparedStatementResult()
    resp.ParseFromString(any_msg.value)
    return resp


def _execute_prepared(client: fl.FlightClient, handle: bytes):
    """Helper: run ``CommandPreparedStatementQuery{handle}`` end-to-end."""
    cmd = fsql_pb.CommandPreparedStatementQuery()
    cmd.prepared_statement_handle = handle
    descriptor = _descriptor_for(cmd, "CommandPreparedStatementQuery")
    info = client.get_flight_info(descriptor)
    return client.do_get(info.endpoints[0].ticket).read_all()


def test_prepared_statement_measure(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    resp = _create_prepared(client, "SELECT order_count FROM orders")
    assert resp.prepared_statement_handle
    table = _execute_prepared(client, resp.prepared_statement_handle)
    assert table.column_names == ["order_count"]
    assert table.num_rows == 1
    assert int(table.to_pylist()[0]["order_count"]) > 0


def test_prepared_statement_binds_a_parameter(flight_demo_server: tuple[str, int]) -> None:
    _host, port = flight_demo_server
    (sample,) = Prepared(port, "SELECT id FROM orders LIMIT 1").execute().to_pylist()
    prepared = Prepared(port, "SELECT COUNT(*) AS n FROM orders WHERE id = ?")
    assert [f.type for f in prepared.parameter_schema] == [pa.utf8()]
    assert prepared.run(sample["id"]).to_pylist() == [{"n": 1}]
    assert prepared.run("no' OR '1'='1").to_pylist() == [{"n": 0}]


def _recent_window() -> tuple[str, str]:
    """The current month and the eleven before it: the demo's dates end today."""
    today = dt.date.today()
    months = today.year * 12 + today.month - 1 - 11
    return dt.date(months // 12, months % 12 + 1, 1).isoformat(), today.isoformat()


def test_prepared_statement_time_grain(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    start, end = _recent_window()
    sql = (
        "SELECT DATE_TRUNC('month', ordered_at) AS m, order_count FROM orders "
        f"WHERE ordered_at BETWEEN '{start}' AND '{end}' "
        "ORDER BY m"
    )
    resp = _create_prepared(client, sql)
    table = _execute_prepared(client, resp.prepared_statement_handle)
    assert table.column_names == ["m", "order_count"]
    assert 1 <= table.num_rows <= 12
    for row in table.to_pylist():
        assert int(row["order_count"]) > 0


def test_prepared_statement_cross_model_dim(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    resp = _create_prepared(
        client, "SELECT customers.name, order_count FROM orders",
    )
    table = _execute_prepared(client, resp.prepared_statement_handle)
    assert table.column_names == ["name", "order_count"]
    assert table.num_rows > 0


def test_prepared_statement_info_schema_columns(
    flight_demo_server: tuple[str, int],
) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    resp = _create_prepared(client, "SELECT * FROM INFORMATION_SCHEMA.COLUMNS")
    table = _execute_prepared(client, resp.prepared_statement_handle)
    kinds = {r["column_name"]: r["column_kind"] for r in table.to_pylist()
             if (r["table_schema"], r["table_name"]) == ("jaffle_shop", "orders")}
    assert [c for c, kind in kinds.items() if kind == "FIELD"] == ORDERS_FIELDS
    assert kinds["order_count"] == "MEASURE"


@pytest.mark.parametrize("relation", ["METRICS", "DIMENSIONS"])
def test_the_metric_and_dimension_registries_are_gone(flight_demo_server: tuple[str, int], relation: str) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    with pytest.raises(pa.ArrowException, match=f"(?i){relation}"):
        _create_prepared(client, f"SELECT * FROM INFORMATION_SCHEMA.{relation}")


@pytest.mark.parametrize(
    "probe_sql",
    [
        "SELECT 1",
        "SELECT NULL WHERE 1=0",
        "SELECT version()",
        "SELECT current_database()",
    ],
)
def test_prepared_statement_probe_queries(
    flight_demo_server: tuple[str, int], probe_sql: str,
) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    resp = _create_prepared(client, probe_sql)
    table = _execute_prepared(client, resp.prepared_statement_handle)
    if "1=0" in probe_sql:
        assert table.num_rows == 0
    else:
        assert table.num_rows == 1
    assert table.num_columns >= 1


# ----- error paths -----------------------------------------------------------


def test_select_star_returns_the_fields(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    resp = _create_prepared(client, "SELECT * FROM orders LIMIT 1")
    table = _execute_prepared(client, resp.prepared_statement_handle)
    assert table.column_names == [*ORDERS_FIELDS, *ORDERS_MEASURES]
    assert table.num_rows == 1


def test_a_generated_metric_name_is_no_column(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    with pytest.raises(pa.ArrowInvalid, match="row_count"):
        _create_prepared(client, "SELECT row_count FROM orders")


def test_dml_rejected(flight_demo_server: tuple[str, int]) -> None:
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    with pytest.raises(fl.FlightServerError) as excinfo:
        _create_prepared(client, "INSERT INTO orders VALUES (1)")
    assert "read-only" in str(excinfo.value).lower()


def test_close_prepared_statement(flight_demo_server: tuple[str, int]) -> None:
    """``ActionClosePreparedStatementRequest`` is a no-op; it must complete cleanly."""
    host, port = flight_demo_server
    client = _client(host=host, port=port)
    resp = _create_prepared(client, "SELECT 1")
    close_req = fsql_pb.ActionClosePreparedStatementRequest()
    close_req.prepared_statement_handle = resp.prepared_statement_handle
    list(client.do_action(
        fl.Action("ClosePreparedStatement", close_req.SerializeToString()),
    ))


# ----- bearer-token auth -----------------------------------------------------


def test_auth_positive(
    flight_demo_server_with_token: tuple[str, int, str],
) -> None:
    """With the correct bearer token attached on every RPC, the server accepts."""
    host, port, token = flight_demo_server_with_token
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(fsql_pb.CommandGetCatalogs(), "CommandGetCatalogs")
    info = client.get_flight_info(descriptor, options=_bearer_options(token))
    table = client.do_get(
        info.endpoints[0].ticket, options=_bearer_options(token),
    ).read_all()
    rows = table.to_pylist()
    assert any(r["catalog_name"] == "slayer" for r in rows)


def test_auth_negative_missing_token(
    flight_demo_server_with_token: tuple[str, int, str],
) -> None:
    """Without an Authorization header the server rejects with UNAUTHENTICATED."""
    host, port, _token = flight_demo_server_with_token
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(fsql_pb.CommandGetCatalogs(), "CommandGetCatalogs")
    with pytest.raises(fl.FlightUnauthenticatedError):
        client.get_flight_info(descriptor)


def test_auth_negative_wrong_token(
    flight_demo_server_with_token: tuple[str, int, str],
) -> None:
    host, port, _token = flight_demo_server_with_token
    client = _client(host=host, port=port)
    descriptor = _descriptor_for(fsql_pb.CommandGetCatalogs(), "CommandGetCatalogs")
    options = _bearer_options("wrong")
    with pytest.raises(fl.FlightUnauthenticatedError):
        client.get_flight_info(descriptor, options=options)


# ----- concurrency -----------------------------------------------------------


def test_n10_concurrent_prepared_statements(flight_demo_server: tuple[str, int]) -> None:
    """Ten parallel prepared-statement round-trips against the same server."""
    host, port = flight_demo_server

    results: list[int] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker() -> None:
        try:
            client = _client(host=host, port=port)
            resp = _create_prepared(client, "SELECT order_count FROM orders")
            table = _execute_prepared(client, resp.prepared_statement_handle)
            with lock:
                results.append(int(table.to_pylist()[0]["order_count"]))
        except BaseException as exc:  # noqa: BLE001  # NOSONAR(S5754) — capture threading errors for assert
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=60)

    assert not errors, f"concurrent workers raised: {errors!r}"
    assert len(results) == 10
    assert len(set(results)) == 1
    assert results[0] > 0
