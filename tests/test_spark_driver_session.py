"""Spark's driver layer on a fake impyla: one server session per connection, a timed-out statement renewing it, its
``DESCRIBE`` reflection, array cells and the statement-timeout failure (spec: database/execution › Spark enforces the
statement timeout)."""

from __future__ import annotations

import gc
import sys
import types
from typing import Any

import pytest
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.errors import StatementTimedOut
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.reflection import TableLocation
from slayer.sql.dialects.spark import _share_one_session
from tests._engine_helpers import disposable_engine

SPARK = dialect_for_ds_type("spark")
TIMED_OUT_STATE = 8


class _OperationalError(Exception):
    pass


class _State:
    _VALUES_TO_NAMES = {2: "FINISHED_STATE", 5: "ERROR_STATE"}


class _Session:
    def __init__(self, server: _Server, configuration: Any) -> None:
        self.server, self.configuration, self.closed = server, configuration, False
        self.number = len(server.sessions)
        server.sessions.append(self)

    def close(self) -> None:
        if self.closed:
            raise RuntimeError("Session does not exist!")
        self.closed = True


class _Server:
    """Statements by session number; ``SLOW …`` runs past the timeout, and the server then drops the session."""

    def __init__(self) -> None:
        self.sessions: list[_Session] = []
        self.ran: list[tuple[int, str]] = []
        self.transport_closed = False
        #: A statement that fails, and whether opening a session fails.
        self.refused: str | None = None
        self.unreachable = False

    def open_session(self, user: str, configuration: Any) -> _Session:
        if self.unreachable:
            raise ConnectionError("transport dropped")
        return _Session(self, configuration)

    def close(self) -> None:
        self.transport_closed = True


class _Cursor:
    """impyla's cursor as far as Spark's driver layer reads it; collecting an unclosed one closes its session."""

    def __init__(self, session: _Session) -> None:
        self.session, self._closed, self._last_operation_active = session, False, False

    def execute(self, operation: str, *_args: Any, **_kwargs: Any) -> None:
        if self.session.closed:
            raise _OperationalError("Invalid SessionHandle")
        self.session.server.ran.append((self.session.number, operation))
        if operation == self.session.server.refused:
            raise _OperationalError("Operation is in ERROR_STATE")
        self._last_operation_active = True
        state = TIMED_OUT_STATE if operation.startswith("SLOW") else 2
        if operation.startswith("SLOW"):
            self.session.closed = True
        if self._op_state_is_error(_State._VALUES_TO_NAMES[state]):
            raise _OperationalError("Operation is in ERROR_STATE")

    def _op_state_is_error(self, operation_state: str) -> bool:
        return operation_state == "ERROR_STATE"

    def close_operation(self) -> None:
        if self._last_operation_active and self.session.closed:
            raise _OperationalError("Invalid OperationHandle")
        self._last_operation_active = False

    def close(self) -> None:
        self.close_operation()
        self.session.close()
        self._closed = True

    def __del__(self) -> None:
        if not self._closed and not self.session.closed:
            self.session.closed = True


_DRIVER = types.ModuleType("tests._fake_impyla_driver")
_DRIVER.TOperationState = _State  # pyright: ignore[reportAttributeAccessIssue]
_DRIVER.HiveServer2Cursor = _Cursor  # pyright: ignore[reportAttributeAccessIssue]
_DRIVER.OperationalError = _OperationalError  # pyright: ignore[reportAttributeAccessIssue]


class _Connection:
    def __init__(self, *, database: str | None = "sales") -> None:
        self.service, self.default_db = _Server(), database

    def close(self) -> None:
        self.service.close()

    def cursor(self, **_options: Any) -> _Cursor:
        raise AssertionError("replaced by the shared session")


_Connection.__module__ = _DRIVER.__name__


@pytest.fixture(autouse=True)
def _driver(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, _DRIVER.__name__, _DRIVER)
    monkeypatch.setattr(_State, "_VALUES_TO_NAMES", dict(_State._VALUES_TO_NAMES))


def _shared(**kwargs: Any) -> _Connection:
    connection = _Connection(**kwargs)
    _share_one_session(connection)
    return connection


def _run(connection: Any, sql: str) -> None:
    cursor = connection.cursor()
    try:
        cursor.execute(sql)
    finally:
        cursor.close()


def test_every_cursor_reads_one_session() -> None:
    connection = _shared()
    for sql in ("SET spark.sql.thriftServer.queryTimeout = 30", "SELECT 1", "SELECT 2"):
        _run(connection, sql)
    assert connection.service.ran == [(0, "SET spark.sql.thriftServer.queryTimeout = 30"), (0, "SELECT 1"),
                                      (0, "SELECT 2")]
    assert [s.configuration for s in connection.service.sessions] == [{"use:database": "sales"}]
    assert connection.default_db is None


def test_a_connection_without_a_database_uses_none() -> None:
    connection = _shared(database=None)
    _run(connection, "SELECT 1")
    assert connection.service.ran == [(0, "SELECT 1")]
    assert connection.service.sessions[0].configuration is None


def test_a_collected_cursor_leaves_the_session_open() -> None:
    connection = _shared()
    cursor = connection.cursor()
    cursor.execute("SELECT 1")
    del cursor
    gc.collect()
    _run(connection, "SELECT 2")
    assert connection.service.ran[-1] == (0, "SELECT 2")
    assert not connection.service.sessions[0].closed


def test_a_timed_out_statement_renews_the_session_with_its_settings() -> None:
    connection = _shared()
    _run(connection, "SET spark.sql.thriftServer.queryTimeout = 30")
    _run(connection, "SET spark.sql.thriftServer.queryTimeout = 2")
    with pytest.raises(_OperationalError) as info:
        _run(connection, "SLOW")
    assert SPARK.statement_timed_out(info.value)
    _run(connection, "SELECT 1")
    assert connection.service.ran[-2:] == [(1, "SET spark.sql.thriftServer.queryTimeout = 2"), (1, "SELECT 1")]
    assert connection.service.sessions[1].configuration == {"use:database": "sales"}


def test_another_failure_keeps_the_session() -> None:
    connection = _shared()
    cursor = connection.cursor()
    cursor._op_state_is_error("ERROR_STATE")
    assert not SPARK.statement_timed_out(_OperationalError("Operation is in ERROR_STATE"))
    assert len(connection.service.sessions) == 1


def test_an_ordinary_error_keeps_the_session() -> None:
    connection = _shared()
    connection.service.refused = "BAD"
    with pytest.raises(_OperationalError) as info:
        _run(connection, "BAD")
    assert not SPARK.statement_timed_out(info.value)
    _run(connection, "SELECT 1")
    assert connection.service.ran[-1] == (0, "SELECT 1")
    assert len(connection.service.sessions) == 1


_TIMEOUT_30 = "SET spark.sql.thriftServer.queryTimeout = 30"


def test_a_failed_setting_replay_closes_the_new_session_and_keeps_the_timeout() -> None:
    connection = _shared()
    _run(connection, _TIMEOUT_30)
    connection.service.refused = _TIMEOUT_30
    with pytest.raises(_OperationalError) as info:
        _run(connection, "SLOW")
    assert SPARK.statement_timed_out(info.value)
    assert any("Renewing the server session failed" in note for note in info.value.__notes__)
    assert connection.service.sessions[1].closed


def test_after_a_failed_renewal_the_next_cursor_opens_a_session() -> None:
    connection = _shared()
    _run(connection, _TIMEOUT_30)
    connection.service.unreachable = True
    with pytest.raises(_OperationalError) as info:
        _run(connection, "SLOW")
    assert SPARK.statement_timed_out(info.value)
    connection.service.unreachable = False
    _run(connection, "SELECT 1")
    assert connection.service.ran[-2:] == [(1, _TIMEOUT_30), (1, "SELECT 1")]


def test_closing_closes_the_session_then_the_transport() -> None:
    connection = _shared()
    _run(connection, "SELECT 1")  # the first cursor opens the session
    connection.close()
    assert connection.service.sessions[0].closed
    assert connection.service.transport_closed


# ---------------------------------------------------------------------------
# A statement the server stopped at its timeout is a StatementTimedOut
# ---------------------------------------------------------------------------


class _TimingOutDialect:
    def statement_timed_out(self, exc: BaseException) -> bool:
        return "no such table" in str(exc)


def test_a_server_timeout_is_a_statement_timed_out() -> None:
    with disposable_engine("sqlite://") as engine:
        engine_factory._attach_statement_timeout_listener(
            engine=engine, datasource=DatasourceConfig(name="ds", type="sqlite", database=":memory:"),
            dialect=_TimingOutDialect(),  # pyright: ignore[reportArgumentType]
        )
        with engine.connect() as conn, pytest.raises(StatementTimedOut, match="'ds'"):
            conn.exec_driver_sql("SELECT * FROM missing")


def test_only_a_dialect_reading_server_timeouts_gets_the_listener() -> None:
    assert dialect_for_ds_type("spark").reports_statement_timeouts
    assert not dialect_for_ds_type("sqlite").reports_statement_timeouts


# ---------------------------------------------------------------------------
# DESCRIBE reflection, result types and array cells
# ---------------------------------------------------------------------------


class _Catalog:
    """A catalog connection answering each statement with canned rows."""

    def __init__(self, answers: dict[str, list[tuple[Any, ...]]]) -> None:
        self.answers, self.sent = answers, []

    def exec_driver_sql(self, sql: str) -> Any:
        self.sent.append(sql)
        rows = self.answers[sql]
        return types.SimpleNamespace(fetchall=lambda: rows)


_DESCRIBED = [
    ("ordered_at", "timestamp_ntz", None), ("paid_at", "timestamp", "Paid"), ("skills", "array<string>", None),
    ("price", "decimal(10,2)", None), ("day", "date", None),
    ("# Partition Information", "", ""), ("# col_name", "data_type", "comment"), ("day", "date", None),
]


def test_columns_are_read_from_describe() -> None:
    catalog = _Catalog({"DESCRIBE sales.orders": _DESCRIBED})
    columns = SPARK.reflect_columns(connection=catalog, inspector=None, table="orders",  # pyright: ignore[reportArgumentType]
                                    schema="sales", catalog=None)
    assert [(c.name, c.narrowed_type, c.element_type, c.comment) for c in columns] == [
        ("ordered_at", DataType.DATETIME, None, None), ("paid_at", DataType.DATETIME_TZ, None, "Paid"),
        ("skills", DataType.ARRAY, DataType.STRING, None), ("price", DataType.DECIMAL, None, None),
        ("day", DataType.DATE, None, None),
    ]


def test_a_column_named_with_a_hash_is_a_column() -> None:
    rows = [("id", "int", None), ("#flag", "boolean", None), ("amount", "double", None)]  # probed on 3.5 and 4.3
    catalog = _Catalog({"DESCRIBE sales.orders": rows})
    columns = SPARK.reflect_columns(connection=catalog, inspector=None, table="orders",  # pyright: ignore[reportArgumentType]
                                    schema="sales", catalog=None)
    assert [c.name for c in columns] == ["id", "#flag", "amount"]


def test_the_table_comment_is_read_from_describe_extended() -> None:
    rows = [*_DESCRIBED, ("", "", ""), ("# Detailed Table Information", "", ""), ("Table", "orders", ""),
            ("Comment", "All orders", "")]
    catalog = _Catalog({"DESCRIBE EXTENDED sales.orders": rows})
    location = TableLocation(name="orders", schema_name="sales")
    assert SPARK.reflect_table_comment(connection=catalog, inspector=None, location=location) == "All orders"  # pyright: ignore[reportArgumentType]


def test_a_table_without_a_comment() -> None:
    catalog = _Catalog({"DESCRIBE EXTENDED sales.orders": [*_DESCRIBED, ("# Detailed Table Information", "", "")]})
    location = TableLocation(name="orders", schema_name="sales")
    assert SPARK.reflect_table_comment(connection=catalog, inspector=None, location=location) is None  # pyright: ignore[reportArgumentType]


def test_the_type_probe_is_described() -> None:
    statement = SPARK.describe_result_statement(exp.National(this="SELECT a FROM t"))
    assert statement is not None
    assert statement.sql(dialect="spark") == "DESCRIBE QUERY SELECT a FROM t"
    types_ = SPARK.read_result_description([
        {"col_name": "a", "data_type": "timestamp_ntz"}, {"col_name": "b", "data_type": "timestamp"},
        {"col_name": "c", "data_type": "array<int>"}, {"col_name": "d", "data_type": "bigint"},
    ])
    assert {n: (t.type, t.element_type) for n, t in types_.items()} == {
        "a": (DataType.DATETIME, None), "b": (DataType.DATETIME_TZ, None), "c": (DataType.ARRAY, DataType.INTEGER),
        "d": (DataType.INTEGER, None)}


def test_databricks_keeps_its_type_probe() -> None:
    assert dialect_for_ds_type("databricks").describe_result_statement(exp.National(this="SELECT 1")) is None


@pytest.mark.parametrize("cell", ['["Oslo","Rome"]', b'["Oslo","Rome"]'])
def test_an_array_cell_reads_as_a_list(cell: str | bytes) -> None:
    readers = SPARK.result_readers([("c", "ARRAY"), ("s", "STRING")])
    assert set(readers) == {0}
    assert readers[0](cell) == ["Oslo", "Rome"]
