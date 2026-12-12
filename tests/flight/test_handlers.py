"""Flight SQL command dispatch over the scott model: catalog commands, the command decoder, prepared statements and
their parameter binding, and the one-workflow-at-a-time rule."""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
import time
from collections.abc import Coroutine, Iterator
from pathlib import Path
from typing import Any, TypeVar, cast

import pyarrow as pa
import pyarrow.flight as fl
import pytest
from google.protobuf.any_pb2 import Any as PbAny
from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.database import engine_factory
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.flight import _flight_sql_pb2 as fsql_pb
from slayer.flight.handlers import (
    FlightHandlers,
    _COMMAND_BY_TYPE_URL,
    _pack_any,
    decode_command,
    decode_ticket,
)
from slayer.flight.server import build_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._arrow_types import ArrowSchema, ArrowTable
from tests._dev2172_fixtures import FacadeStore
from tests._slayer_sql_fixtures import seal_database
from tests.facade._served_catalog import add_datasets
from tests._wire_fixtures import (
    MODEL,
    SCOTT_TABLES,
    Prepared,
    flight_client,
    flight_rows,
    flight_run,
    flight_schema,
    scott_store,
)

_T = TypeVar("_T")
BY_DEPARTMENT = f"SELECT deptno, AGG(sum_sal) AS s, hiredate FROM {MODEL}.emp GROUP BY deptno, hiredate"
NAMES_OF_A_DEPARTMENT = f"SELECT ename FROM {MODEL}.emp WHERE deptno = ? ORDER BY ename"
DEPARTMENT_10 = [("CLARK",), ("KING",), ("MILLER",)]
DEPARTMENT_20 = [("ADAMS",), ("FORD",), ("JONES",), ("SCOTT",), ("SMITH",)]


class Running(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    handlers: FlightHandlers
    port: int


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> Iterator[FacadeStore]:
    held = scott_store(tmp_path_factory.mktemp("flight_handlers"))
    yield held
    engine_factory.invalidate_engine(held.datasource)


@pytest.fixture(scope="module")
def running(store: FacadeStore) -> Iterator[Running]:
    engine = SlayerQueryEngine(storage=store.storage)
    handlers = FlightHandlers(engine=engine)
    server = build_server(host="127.0.0.1", port=0, handlers=handlers)
    thread = threading.Thread(target=server.serve, daemon=True)
    thread.start()
    try:
        yield Running(handlers=handlers, port=server.port)
    finally:
        server.shutdown()
        server.wait()
        engine.close()


@pytest.fixture
def handlers(running: Running) -> FlightHandlers:
    return running.handlers


@pytest.fixture
def port(running: Running) -> int:
    return running.port


# --- catalog handlers --------------------------------------------------------


def test_get_catalogs_returns_one_row_named_slayer(handlers: FlightHandlers) -> None:
    assert handlers.handle_get_catalogs().to_pylist() == [{"catalog_name": "slayer"}]


def test_get_db_schemas_returns_one_row_per_model(handlers: FlightHandlers) -> None:
    table = handlers.handle_get_db_schemas(fsql_pb.CommandGetDbSchemas())
    assert table.to_pylist() == [{"catalog_name": "slayer", "db_schema_name": MODEL}]


def test_get_tables_returns_datasets_with_table_type(handlers: FlightHandlers) -> None:
    rows = handlers.handle_get_tables(fsql_pb.CommandGetTables()).to_pylist()
    assert sorted(rows, key=lambda r: r["table_name"]) == [
        {"catalog_name": "slayer", "db_schema_name": MODEL, "table_name": name, "table_type": "TABLE"}
        for name in sorted(SCOTT_TABLES)
    ]


def test_get_table_types_returns_three_rows(handlers: FlightHandlers) -> None:
    assert handlers.handle_get_table_types().to_pylist() == [
        {"table_type": "TABLE"},
        {"table_type": "VIEW"},
        {"table_type": "SEMANTIC_MODEL"},
    ]


# --- stubbed handlers --------------------------------------------------------


def _command(name: str, **fields: str) -> Any:
    command = getattr(fsql_pb, name)()  # pyright: ignore[reportAttributeAccessIssue]
    for field, value in fields.items():
        setattr(command, field, value)
    return command


def test_get_primary_keys_lists_a_declared_key(handlers: FlightHandlers) -> None:
    table: ArrowTable = handlers.handle_get_primary_keys(_command("CommandGetPrimaryKeys", db_schema=MODEL,
                                                                  table="emp"))
    assert [(r["table_name"], r["column_name"], r["key_name"], r["key_sequence"]) for r in table.to_pylist()] == [
        ("emp", "empno", "emp_pkey", 1)]
    assert table.schema.field("key_sequence").type == pa.int32()


def test_keys_handlers_list_a_foreign_key_with_a_consistent_schema(handlers: FlightHandlers) -> None:
    by_dept = ("emp_to_dept_fkey", "emp", "deptno", "dept", "deptno")
    for tbl in (
        handlers.handle_get_exported_keys(_command("CommandGetExportedKeys", db_schema=MODEL, table="dept")),
        handlers.handle_get_imported_keys(_command("CommandGetImportedKeys", db_schema=MODEL, table="emp")),
        handlers.handle_get_cross_reference(_command("CommandGetCrossReference", pk_db_schema=MODEL, pk_table="dept",
                                                     fk_db_schema=MODEL, fk_table="emp")),
    ):
        assert by_dept in {(r["fk_key_name"], r["fk_table_name"], r["fk_column_name"], r["pk_table_name"],
                            r["pk_column_name"]) for r in tbl.to_pylist()}
        assert "pk_table_name" in tbl.schema.names
        assert "fk_column_name" in tbl.schema.names


#: The Flight SQL spec's key schemas: (name, nullable) in order.
PRIMARY_KEY_FIELDS = [("catalog_name", True), ("db_schema_name", True), ("table_name", False), ("column_name", False),
                      ("key_name", True), ("key_sequence", False)]
FOREIGN_KEY_FIELDS = [
    ("pk_catalog_name", True), ("pk_db_schema_name", True), ("pk_table_name", False), ("pk_column_name", False),
    ("fk_catalog_name", True), ("fk_db_schema_name", True), ("fk_table_name", False), ("fk_column_name", False),
    ("key_sequence", False), ("fk_key_name", True), ("pk_key_name", True), ("update_rule", False),
    ("delete_rule", False)]


def test_key_schemas_follow_the_spec(handlers: FlightHandlers) -> None:
    primary = handlers.handle_get_primary_keys(_command("CommandGetPrimaryKeys", db_schema=MODEL, table="emp")).schema
    assert [(f.name, f.nullable) for f in primary] == PRIMARY_KEY_FIELDS
    for tbl in (
        handlers.handle_get_exported_keys(_command("CommandGetExportedKeys", db_schema=MODEL, table="dept")),
        handlers.handle_get_imported_keys(_command("CommandGetImportedKeys", db_schema=MODEL, table="emp")),
        handlers.handle_get_cross_reference(_command("CommandGetCrossReference", pk_db_schema=MODEL, pk_table="dept",
                                                     fk_db_schema=MODEL, fk_table="emp")),
    ):
        assert [(f.name, f.nullable) for f in tbl.schema] == FOREIGN_KEY_FIELDS


KEYS = "keys"


def _int(name: str, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.INTEGER, **extra)


def _to_lines(name: str, order: str, line: str) -> DatasetRelationship:
    return DatasetRelationship(name=name, to="lines", from_columns=[line, order], to_columns=["line_no", "order_id"])


#: ``shipments`` holds two foreign keys onto ``lines``' composite key, the later name declared first.
KEYS_DATASETS = [
    SlayerDataset(name="lines", data_source=KEYS, sql_table="lines",
                  fields=[_int("order_id", primary_key=True), _int("line_no", primary_key=True)]),
    SlayerDataset(name="shipments", data_source=KEYS, sql_table="shipments",
                  fields=[_int("id", primary_key=True), _int("order_id"), _int("line_no"), _int("ret_order_id"),
                          _int("ret_line_no")],
                  relationships=[_to_lines("ship_return", "ret_order_id", "ret_line_no"),
                                 _to_lines("ship_line", "order_id", "line_no")]),
]


@pytest.fixture(scope="module")
def keyed(tmp_path_factory: pytest.TempPathFactory) -> Iterator[FlightHandlers]:
    """Handlers over scott and the datasource ``keys``."""
    base = tmp_path_factory.mktemp("flight_keys")
    held = scott_store(base)
    asyncio.run(add_datasets(held.storage, base, {KEYS: KEYS_DATASETS}))
    engine = SlayerQueryEngine(storage=held.storage)
    try:
        yield FlightHandlers(engine=engine)
    finally:
        engine.close()
        engine_factory.invalidate_engine(held.datasource)


def _key_rows(table: ArrowTable) -> list[tuple[object, object, object]]:
    return [(r["fk_key_name"], r["key_sequence"], r["fk_column_name"]) for r in table.to_pylist()]


#: Grouped per foreign key, by ``fk_key_name`` then ``key_sequence``.
BY_FOREIGN_KEY = [("ship_line_fkey", 1, "order_id"), ("ship_line_fkey", 2, "line_no"),
                  ("ship_return_fkey", 1, "ret_order_id"), ("ship_return_fkey", 2, "ret_line_no")]
#: Both keys reference ``lines_pkey``: by ``pk_key_name`` then ``key_sequence``.
BY_PRIMARY_KEY = [("ship_line_fkey", 1, "order_id"), ("ship_return_fkey", 1, "ret_order_id"),
                  ("ship_line_fkey", 2, "line_no"), ("ship_return_fkey", 2, "ret_line_no")]


def test_key_rows_are_in_spec_order(keyed: FlightHandlers) -> None:
    assert _key_rows(keyed.handle_get_exported_keys(
        _command("CommandGetExportedKeys", db_schema=KEYS, table="lines"))) == BY_FOREIGN_KEY
    assert _key_rows(keyed.handle_get_imported_keys(
        _command("CommandGetImportedKeys", db_schema=KEYS, table="shipments"))) == BY_PRIMARY_KEY
    assert _key_rows(keyed.handle_get_cross_reference(_command(
        "CommandGetCrossReference", pk_db_schema=KEYS, pk_table="lines", fk_db_schema=KEYS,
        fk_table="shipments"))) == BY_PRIMARY_KEY
    primary = keyed.handle_get_primary_keys(_command("CommandGetPrimaryKeys", db_schema=KEYS, table="lines"))
    assert [(r["key_name"], r["key_sequence"], r["column_name"]) for r in primary.to_pylist()] == [
        ("lines_pkey", 1, "order_id"), ("lines_pkey", 2, "line_no")]


def test_get_xdbc_type_info_lists_arrow_types(handlers: FlightHandlers) -> None:
    type_names = {r["type_name"] for r in handlers.handle_get_xdbc_type_info().to_pylist()}
    assert {"VARCHAR", "BIGINT", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP"} <= type_names


def test_get_sql_info_includes_server_name_and_version(handlers: FlightHandlers) -> None:
    by_info = {r["info_name"]: r["value"] for r in handlers.handle_get_sql_info().to_pylist()}
    assert by_info[int(fsql_pb.SqlInfo.FLIGHT_SQL_SERVER_NAME)] == "SLayer"
    assert by_info[int(fsql_pb.SqlInfo.FLIGHT_SQL_SERVER_VERSION)]
    assert by_info[int(fsql_pb.SqlInfo.FLIGHT_SQL_SERVER_READ_ONLY)] is True  # pyright: ignore[reportAttributeAccessIssue]


def test_get_sql_info_value_is_the_dense_union_of_the_spec(handlers: FlightHandlers) -> None:
    value = handlers.handle_get_sql_info().schema.field("value").type
    assert pa.types.is_union(value)
    assert value.mode == "dense"
    assert [value.field(i).name for i in range(value.num_fields)] == [
        "string_value", "bool_value", "bigint_value", "int32_bitmask", "string_list", "int32_to_int32_list_map"]


# --- the command decoder -----------------------------------------------------


def test_pack_any_round_trips() -> None:
    inner = fsql_pb.CommandStatementQuery()
    inner.query = "SELECT 1"
    type_url, recovered = decode_command(_pack_any(inner, "CommandStatementQuery"))
    assert type_url.endswith("CommandStatementQuery")
    assert cast(Any, recovered).query == "SELECT 1"


@pytest.mark.parametrize("type_url", sorted(_COMMAND_BY_TYPE_URL))
def test_every_modelled_command_decodes_to_its_message(type_url: str) -> None:
    message = _COMMAND_BY_TYPE_URL[type_url]
    decoded_url, decoded = decode_command(_pack_any(message(), type_url.rsplit(".", 1)[-1]))
    assert decoded_url == type_url
    assert isinstance(decoded, message)


def test_the_put_command_of_a_prepared_statement_is_modelled() -> None:
    assert any(url.endswith(".CommandPreparedStatementQuery") for url in _COMMAND_BY_TYPE_URL)


# --- prepared-statement creation ---------------------------------------------


def _created(handlers: FlightHandlers, sql: str) -> Any:
    """The ``ActionCreatePreparedStatementResult`` for ``sql``, unwrapped from its ``Any``."""
    request = fsql_pb.ActionCreatePreparedStatementRequest()  # pyright: ignore[reportAttributeAccessIssue]
    request.query = sql
    wrapped = PbAny()
    wrapped.ParseFromString(handlers.handle_create_prepared_statement(request))
    assert wrapped.type_url.endswith("ActionCreatePreparedStatementResult"), wrapped.type_url
    result = fsql_pb.ActionCreatePreparedStatementResult()  # pyright: ignore[reportAttributeAccessIssue]
    result.ParseFromString(wrapped.value)
    return result


def _schema(buffer: bytes) -> ArrowSchema:
    return cast(ArrowSchema, pa.ipc.read_schema(pa.py_buffer(buffer)))


def test_create_prepared_statement_returns_handle_and_dataset_schema(handlers: FlightHandlers) -> None:
    result = _created(handlers, BY_DEPARTMENT)
    assert result.prepared_statement_handle
    schema = _schema(result.dataset_schema)
    assert schema.names == ["deptno", "s", "hiredate"]
    assert (schema.field("deptno").type, schema.field("hiredate").type) == (pa.int64(), pa.date32())


def test_create_prepared_statement_returns_the_parameter_schema(handlers: FlightHandlers) -> None:
    result = _created(handlers, NAMES_OF_A_DEPARTMENT)
    assert result.parameter_schema, "no parameter schema"
    parameters = _schema(result.parameter_schema)
    assert [parameters.field(name).type for name in parameters.names] == [pa.int64()]
    assert _schema(result.dataset_schema).names == ["ename"]


def test_a_statement_without_placeholders_has_no_parameters(handlers: FlightHandlers) -> None:
    result = _created(handlers, f"SELECT ename FROM {MODEL}.emp")
    assert _schema(result.dataset_schema).names == ["ename"]
    assert not result.parameter_schema or _schema(result.parameter_schema).names == []


def test_create_prepared_statement_reads_no_database(handlers: FlightHandlers, monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    assert _schema(_created(handlers, BY_DEPARTMENT).dataset_schema).names == ["deptno", "s", "hiredate"]


def test_create_prepared_statement_for_probe_returns_canned_schema(handlers: FlightHandlers) -> None:
    assert _schema(_created(handlers, "SELECT 1").dataset_schema).field("1").type == pa.int64()


def test_close_prepared_statement_is_a_no_op(handlers: FlightHandlers) -> None:
    cmd = fsql_pb.ActionClosePreparedStatementRequest()  # pyright: ignore[reportAttributeAccessIssue]
    cmd.prepared_statement_handle = b"SELECT 1"
    assert handlers.handle_close_prepared_statement(cmd) is None


# --- parameter binding -------------------------------------------------------


def _close(port: int, handle: bytes) -> None:
    request = fsql_pb.ActionClosePreparedStatementRequest()  # pyright: ignore[reportAttributeAccessIssue]
    request.prepared_statement_handle = handle
    with flight_client(port) as client:
        list(client.do_action(fl.Action("ClosePreparedStatement", request.SerializeToString())))  # pyright: ignore[reportPrivateImportUsage]


def _values(*columns: list[int]) -> pa.Table:
    return pa.table([pa.array(c, type=pa.int64()) for c in columns], names=[str(i) for i in range(len(columns))])


def test_a_bind_returns_a_handle_that_carries_its_values(port: int) -> None:
    prepared = Prepared(port, NAMES_OF_A_DEPARTMENT)
    ten = prepared.bind(_values([10]))
    twenty = prepared.bind(_values([20]))
    assert len({ten, twenty, prepared.handle}) == 3
    assert flight_rows(prepared.execute(twenty)) == DEPARTMENT_20
    assert flight_rows(prepared.execute(ten)) == DEPARTMENT_10


def test_a_bound_handle_outlives_a_close(port: int) -> None:
    prepared = Prepared(port, NAMES_OF_A_DEPARTMENT)
    bound = prepared.bind(_values([10]))
    _close(port, bound)
    _close(port, prepared.handle)
    assert [flight_rows(prepared.execute(bound)) for _ in range(2)] == [DEPARTMENT_10, DEPARTMENT_10]


@pytest.mark.parametrize("rows", [_values([10, 20]), _values([])], ids=["two rows", "no row"])
def test_a_bind_takes_exactly_one_row(port: int, rows: pa.Table) -> None:
    prepared = Prepared(port, NAMES_OF_A_DEPARTMENT)
    with pytest.raises(pa.ArrowException, match="(?i)one row"):
        prepared.bind(rows)


def test_a_bind_of_the_wrong_number_of_values_names_both_counts(port: int) -> None:
    prepared, row = Prepared(port, NAMES_OF_A_DEPARTMENT), _values([10], [20])
    with pytest.raises(pa.ArrowException, match=r"(?s)\b1\b.*\b2\b|\b2\b.*\b1\b"):
        prepared.bind(row)


# --- get_flight_info / do_get for SQL ----------------------------------------


def test_get_flight_info_for_probe_builds_canned_schema(handlers: FlightHandlers) -> None:
    info = handlers.get_flight_info_for_sql(fl.FlightDescriptor.for_command(b""), "SELECT 1")  # pyright: ignore[reportPrivateImportUsage]
    assert cast(ArrowSchema, info.schema).field("1").type == pa.int64()
    type_url, msg = decode_ticket(info.endpoints[0].ticket.ticket)
    assert type_url.endswith("TicketStatementQuery")
    assert cast(Any, msg).statement_handle == b"SELECT 1"


def test_get_flight_info_types_a_statement_without_a_database(port: int, monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    schema = cast(ArrowSchema, flight_schema(port, BY_DEPARTMENT))
    assert schema.names == ["deptno", "s", "hiredate"]
    assert (schema.field("deptno").type, schema.field("hiredate").type) == (pa.int64(), pa.date32())


def test_do_get_for_probe_returns_canned_table(handlers: FlightHandlers, port: int) -> None:
    assert isinstance(handlers.do_get_for_sql("SELECT 1"), fl.RecordBatchStream)  # pyright: ignore[reportPrivateImportUsage]
    assert flight_run(port, "SELECT 1").to_pylist() == [{"1": 1}]


def test_do_get_for_information_schema_returns_canned_table(port: int) -> None:
    assert flight_run(port, "SELECT * FROM INFORMATION_SCHEMA.SCHEMATA").to_pylist() == [
        {"catalog_name": "slayer", "schema_name": MODEL},
    ]


def test_do_get_for_dml_is_refused_as_read_only(port: int) -> None:
    with pytest.raises(pa.ArrowException, match="read-only"):
        flight_run(port, f"INSERT INTO {MODEL}.emp VALUES (1)")


def test_do_get_for_text_that_is_no_statement_is_an_invalid_argument(port: int) -> None:
    with pytest.raises(pa.ArrowInvalid):
        flight_run(port, f"SELECT ename FROM {MODEL}.emp WHERE job = 'x'\";--'")


# --- engine workflows --------------------------------------------------------


class _OverlapEngine(SlayerQueryEngine):
    """Records the peak number of engine workflows running at once."""

    def __init__(self, storage: YAMLStorage) -> None:
        super().__init__(storage=storage)
        self._guard = threading.Lock()
        self.active = 0
        self.peak = 0
        self.calls = 0

    def run_sync(self, workflow: Coroutine[Any, Any, _T]) -> _T:
        with self._guard:
            self.calls += 1
            self.active += 1
            self.peak = max(self.peak, self.active)
        try:
            time.sleep(0.05)
            return super().run_sync(workflow)
        finally:
            with self._guard:
                self.active -= 1


@pytest.fixture
def overlap(store: FacadeStore) -> Iterator[_OverlapEngine]:
    engine = _OverlapEngine(store.storage)
    try:
        yield engine
    finally:
        engine.close()


def test_concurrent_queries_run_engine_workflows_one_at_a_time(overlap: _OverlapEngine) -> None:
    handlers = FlightHandlers(engine=overlap)
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda _: handlers.do_get_for_sql("SELECT job FROM emp"), range(4)))
    assert overlap.calls >= 4
    assert overlap.peak == 1


def test_catalog_loading_runs_as_an_engine_workflow(overlap: _OverlapEngine) -> None:
    FlightHandlers(engine=overlap).handle_get_db_schemas(fsql_pb.CommandGetDbSchemas())  # pyright: ignore[reportAttributeAccessIssue]
    assert overlap.calls >= 1


def test_catalog_reads_the_engine_storage_view(store: FacadeStore, tmp_path: Path) -> None:
    empty = SlayerQueryEngine(storage=YAMLStorage(base_dir=str(tmp_path / "empty")))
    scott = SlayerQueryEngine(storage=store.storage)
    try:
        handlers = FlightHandlers(engine=empty)
        assert handlers.handle_get_db_schemas(fsql_pb.CommandGetDbSchemas()).num_rows == 0  # pyright: ignore[reportAttributeAccessIssue]
        empty.storage = scott.storage
        assert handlers.handle_get_db_schemas(fsql_pb.CommandGetDbSchemas()).column("db_schema_name").to_pylist() == [MODEL]  # pyright: ignore[reportAttributeAccessIssue]
    finally:
        empty.close()
        scott.close()
