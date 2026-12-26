"""Flight SQL command handlers.

Decodes incoming Flight SQL commands from ``descriptor.cmd``, ``action.body``
and ticket bytes; dispatches to per-command logic; serialises responses.

A statement is routed by the shared ``slayer.facade`` translator: probes and
catalog queries are answered here, every other statement is a SLayer SQL
statement run through the engine as the text the client sent.

All public methods are synchronous because pyarrow's ``FlightServerBase``
dispatches each RPC on its own gRPC thread. Storage and engine work bridges
through ``engine.run_sync``, one workflow at a time.
"""

from __future__ import annotations

import datetime
import decimal
import logging
import struct
import threading
from collections.abc import Callable, Coroutine, Sequence
from typing import Any, TypeVar

import pyarrow as pa
import pyarrow.flight as fl
from google.protobuf.any_pb2 import Any as PbAny
from pydantic import BaseModel, ConfigDict

import slayer as _slayer
from slayer import otel, usage_reporting
from slayer.core.enums import DataType, TypeKind
from slayer.core.errors import WireDecimalRangeError
from slayer.core.format import encode_text
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import describe_slayer_sql, describe_slayer_sql_parameters, execute_slayer_sql
from slayer.facade.catalog import CATALOG_NAME, FacadeField, FacadeTable, Reading, primary_key_name, read_store
from slayer.facade.catalog_sql import executor_for, measure_type_name
from slayer.facade.datatypes import datatype_to_jdbc
from slayer.facade.rows import RowBatch
from slayer.facade.statements import DEFAULT_CONFORMANCE, conformance_choice, deprecation_text
from slayer.facade.translator import (
    DataStatement,
    InfoSchemaResult,
    PgCatalogResult,
    ProbeResult,
    translate,
)
from slayer.flight import _flight_sql_pb2 as fsql_pb
from slayer.flight.types import DECIMAL_PRECISION, DECIMAL_SCALE, datatype_to_arrow, row_batch_to_arrow

logger = logging.getLogger(__name__)
_T = TypeVar("_T")

#: Arrow field metadata Flight SQL defines: a column's type name, and its remarks.
TYPE_NAME_KEY = b"ARROW:FLIGHT:SQL:TYPE_NAME"
REMARKS_KEY = b"ARROW:FLIGHT:SQL:REMARKS"
#: Opens a prepared-statement handle that carries one bound row after its statement text.
_BOUND_HANDLE = b"\x00slayer-bound\x00"


# Type URL prefix that Flight SQL uses for its ``Any``-wrapped commands.
_TYPE_URL_PREFIX = "type.googleapis.com/arrow.flight.protocol.sql."


_COMMAND_BY_TYPE_URL: dict[str, type] = {
    f"{_TYPE_URL_PREFIX}CommandStatementQuery": fsql_pb.CommandStatementQuery,
    f"{_TYPE_URL_PREFIX}CommandPreparedStatementQuery": fsql_pb.CommandPreparedStatementQuery,
    f"{_TYPE_URL_PREFIX}CommandGetCatalogs": fsql_pb.CommandGetCatalogs,
    f"{_TYPE_URL_PREFIX}CommandGetDbSchemas": fsql_pb.CommandGetDbSchemas,
    f"{_TYPE_URL_PREFIX}CommandGetTables": fsql_pb.CommandGetTables,
    f"{_TYPE_URL_PREFIX}CommandGetTableTypes": fsql_pb.CommandGetTableTypes,
    f"{_TYPE_URL_PREFIX}CommandGetPrimaryKeys": fsql_pb.CommandGetPrimaryKeys,
    f"{_TYPE_URL_PREFIX}CommandGetExportedKeys": fsql_pb.CommandGetExportedKeys,
    f"{_TYPE_URL_PREFIX}CommandGetImportedKeys": fsql_pb.CommandGetImportedKeys,
    f"{_TYPE_URL_PREFIX}CommandGetCrossReference": fsql_pb.CommandGetCrossReference,
    f"{_TYPE_URL_PREFIX}CommandGetXdbcTypeInfo": fsql_pb.CommandGetXdbcTypeInfo,
    f"{_TYPE_URL_PREFIX}CommandGetSqlInfo": fsql_pb.CommandGetSqlInfo,
    f"{_TYPE_URL_PREFIX}TicketStatementQuery": fsql_pb.TicketStatementQuery,
    # Prepared-statement actions arrive Any-wrapped via do_action's body.
    f"{_TYPE_URL_PREFIX}ActionCreatePreparedStatementRequest":
        fsql_pb.ActionCreatePreparedStatementRequest,
    f"{_TYPE_URL_PREFIX}ActionClosePreparedStatementRequest":
        fsql_pb.ActionClosePreparedStatementRequest,
}


def _decode_any(buf: bytes) -> tuple[str, object]:
    """Decode an Any-wrapped Flight SQL command. Returns ``(type_url, message)``."""
    any_msg = PbAny()
    any_msg.ParseFromString(buf)
    msg_cls = _COMMAND_BY_TYPE_URL.get(any_msg.type_url)
    if msg_cls is None:
        raise fl.FlightServerError(
            f"Unknown Flight SQL command type_url: {any_msg.type_url!r}"
        )
    msg = msg_cls()
    msg.ParseFromString(any_msg.value)
    return any_msg.type_url, msg


def _pack_any(msg: object, type_url_suffix: str) -> bytes:
    """Wrap a message in an Any with the standard Flight SQL type_url prefix."""
    any_msg = PbAny()
    any_msg.type_url = f"{_TYPE_URL_PREFIX}{type_url_suffix}"
    any_msg.value = msg.SerializeToString()  # type: ignore[attr-defined]
    return any_msg.SerializeToString()


# --- result-set shapes for the catalog commands ------------------------------


def _arrow_cell(value: object, dt: DataType | None, *, column: str) -> object:  # NOSONAR(S3776) — one fitting rule per wire type
    """An engine value fitted to its column's Arrow type; utf8 columns carry the codec's text form."""
    if value is None:
        return None
    if dt is None or datatype_to_arrow(dt) == pa.utf8():
        return encode_text(value)
    if dt.kind is TypeKind.DECIMAL:
        return _fixed_decimal(value, column=column)
    if dt.kind is TypeKind.DOUBLE and isinstance(value, decimal.Decimal):
        return float(value)
    if dt == DataType.INTEGER and isinstance(value, decimal.Decimal):
        return int(value)
    if dt.kind is TypeKind.DATE and isinstance(value, datetime.datetime):
        return value.date()  # a bucket a database returns as a timestamp
    if dt.kind is TypeKind.TIMESTAMP and isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        return datetime.datetime(value.year, value.month, value.day)
    return value


_DECIMAL_QUANTUM = decimal.Decimal(1).scaleb(-DECIMAL_SCALE)
_DECIMAL_LIMIT = decimal.Decimal(10) ** (DECIMAL_PRECISION - DECIMAL_SCALE)


def _fixed_decimal(value: object, *, column: str) -> decimal.Decimal:
    """A ``Decimal`` cell rounded half away from zero to the wire's scale; too wide a value is refused."""
    exact = value if isinstance(value, decimal.Decimal) else decimal.Decimal(str(value))
    if not exact.is_finite():
        raise WireDecimalRangeError(column=column, value=str(exact), wire="Arrow decimal128(38, 9)", integer_digits=None)
    # ``copy_abs`` ignores the context's precision; a value past the limit is refused before ``quantize`` can trap.
    fitted = exact
    if exact.copy_abs() < _DECIMAL_LIMIT:
        with decimal.localcontext(prec=DECIMAL_PRECISION + 40):
            fitted = exact.quantize(_DECIMAL_QUANTUM, rounding=decimal.ROUND_HALF_UP)
    if fitted.copy_abs() >= _DECIMAL_LIMIT:
        raise WireDecimalRangeError(column=column, value=str(exact), wire="Arrow decimal128(38, 9)",
                                    integer_digits=DECIMAL_PRECISION - DECIMAL_SCALE)
    return fitted


def _fitted_batch(batch: RowBatch) -> RowBatch:
    """``batch`` with each ``Decimal`` cell fitted to the wire's scale, its positional row keys kept."""
    keys: list[str] = getattr(batch, "_row_keys", None) or [c.name for c in batch.columns]
    decimals = [(key, c.name) for key, c in zip(keys, batch.columns) if c.type.kind is TypeKind.DECIMAL]
    if not decimals:
        return batch
    rows = [{**row, **{key: None if row.get(key) is None else _fixed_decimal(row[key], column=name)
                       for key, name in decimals}} for row in batch.rows]
    fitted = RowBatch(columns=batch.columns, rows=rows)
    object.__setattr__(fitted, "_row_keys", keys)
    return fitted


def _field(name: str, datatype: DataType | None, *, measure: bool = False, remarks: str | None = None) -> pa.Field:
    """An Arrow field of ``datatype`` (text when untyped): a measure keeps its base type and marks its type name."""
    base = datatype_to_jdbc(datatype or DataType.STRING)
    metadata: dict[bytes, bytes] = {TYPE_NAME_KEY: (measure_type_name(base) if measure else base).encode()}
    if remarks:
        metadata[REMARKS_KEY] = remarks.encode()
    return pa.field(name, datatype_to_arrow(datatype or DataType.STRING), metadata=metadata)


def _table_schema(table: FacadeTable) -> pa.Schema:
    return pa.schema([_column_field(column) for column in table.columns])


def _column_field(column: FacadeField) -> pa.Field:
    return _field(column.name, column.data_type, measure=column.measure, remarks=column.description)


def _serialise_schema(schema: pa.Schema) -> bytes:
    """``schema`` as Arrow IPC bytes, Flight SQL's wire form of a schema."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, schema):
        pass  # NOSONAR(S108) — opening and closing the stream writes the schema alone
    return sink.getvalue().to_pybytes()


def _parameter_value(column: pa.ChunkedArray, field: pa.Field) -> Any:
    """The one bound value of ``column``; raises ``ValueError`` naming a type no value is read from."""
    kind = field.type
    readable = (pa.types.is_integer, pa.types.is_floating, pa.types.is_decimal, pa.types.is_string,
                pa.types.is_large_string, pa.types.is_boolean, pa.types.is_date, pa.types.is_time,
                pa.types.is_timestamp, pa.types.is_null)
    if not any(check(kind) for check in readable):
        raise ValueError(f"a parameter of type {kind} is not supported; bind a boolean, integer, numeric, float, "
                         "text, date, time or timestamp value")
    return column[0].as_py()


class Statement(BaseModel):
    """A statement handle read back: its text and, once bound, the value of each parameter."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    sql: str
    values: list[Any] | None = None


def bound_handle(sql: str, row: pa.Table) -> bytes:
    """A prepared-statement handle carrying ``sql`` and the one row of values bound to it: no server state."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, row.schema) as stream:
        stream.write_table(row)
    text = sql.encode("utf-8")
    return _BOUND_HANDLE + struct.pack(">I", len(text)) + text + sink.getvalue().to_pybytes()


def read_handle(handle: bytes) -> Statement:
    """The statement of ``handle``: plain statement text, or a bound handle's text and values."""
    if not handle.startswith(_BOUND_HANDLE):
        return Statement(sql=handle.decode("utf-8"))
    at = len(_BOUND_HANDLE)
    (size,) = struct.unpack_from(">I", handle, at)
    text = handle[at + 4:at + 4 + size]
    row = pa.ipc.open_stream(handle[at + 4 + size:]).read_all()
    return Statement(sql=text.decode("utf-8"),
                      values=[_parameter_value(row.column(i), row.schema.field(i)) for i in range(row.num_columns)])


def _empty_table(schema: pa.Schema) -> pa.Table:
    return pa.Table.from_pylist([], schema=schema)


def _table_to_record_batch_stream(table: pa.Table) -> fl.RecordBatchStream:
    return fl.RecordBatchStream(table)


# Flight SQL fixed result-set schemas (from the Apache Arrow Flight SQL spec).

_SCHEMA_GET_CATALOGS = pa.schema([pa.field("catalog_name", pa.utf8())])

_SCHEMA_GET_DB_SCHEMAS = pa.schema([
    pa.field("catalog_name", pa.utf8()),
    pa.field("db_schema_name", pa.utf8()),
])

_SCHEMA_GET_TABLES = pa.schema([
    pa.field("catalog_name", pa.utf8()),
    pa.field("db_schema_name", pa.utf8()),
    pa.field("table_name", pa.utf8()),
    pa.field("table_type", pa.utf8()),
])
_SCHEMA_GET_TABLES_WITH_SCHEMA = _SCHEMA_GET_TABLES.append(pa.field("table_schema", pa.binary()))

_SCHEMA_GET_TABLE_TYPES = pa.schema([pa.field("table_type", pa.utf8())])

_SCHEMA_GET_PRIMARY_KEYS = pa.schema([
    pa.field("catalog_name", pa.utf8()),
    pa.field("db_schema_name", pa.utf8()),
    pa.field("table_name", pa.utf8(), nullable=False),
    pa.field("column_name", pa.utf8(), nullable=False),
    pa.field("key_name", pa.utf8()),
    pa.field("key_sequence", pa.int32(), nullable=False),
])
_PRIMARY_KEY_ORDER = ("catalog_name", "db_schema_name", "table_name", "key_name", "key_sequence")

#: Flight SQL's ``NO_ACTION`` update and delete rule.
_NO_ACTION = 3


class _KeyFilter(BaseModel):
    """A key command's catalog, schema and table filter."""

    catalog: str | None = None
    db_schema: str | None = None
    table: str


def _optional(message: Any, name: str) -> str | None:
    """Optional field ``name`` of a Flight SQL command, ``None`` when unset."""
    return getattr(message, name) if message.HasField(name) else None


def _named(row: dict[str, Any], side: str, where: Any) -> bool:
    """Whether a key row's ``side`` (``pk`` or ``fk``) table is the one ``where`` names."""
    catalog = where.catalog if isinstance(where, _KeyFilter) else _optional(where, "catalog")
    schema = where.db_schema if isinstance(where, _KeyFilter) else _optional(where, "db_schema")
    return (catalog in (None, CATALOG_NAME) and schema in (None, row[f"{side}_db_schema_name"])
            and row[f"{side}_table_name"] == where.table)


_SCHEMA_GET_KEYS = pa.schema([
    pa.field("pk_catalog_name", pa.utf8()),
    pa.field("pk_db_schema_name", pa.utf8()),
    pa.field("pk_table_name", pa.utf8(), nullable=False),
    pa.field("pk_column_name", pa.utf8(), nullable=False),
    pa.field("fk_catalog_name", pa.utf8()),
    pa.field("fk_db_schema_name", pa.utf8()),
    pa.field("fk_table_name", pa.utf8(), nullable=False),
    pa.field("fk_column_name", pa.utf8(), nullable=False),
    pa.field("key_sequence", pa.int32(), nullable=False),
    pa.field("fk_key_name", pa.utf8()),
    pa.field("pk_key_name", pa.utf8()),
    pa.field("update_rule", pa.uint8(), nullable=False),
    pa.field("delete_rule", pa.uint8(), nullable=False),
])
#: Spec row orders: exported keys by the foreign key, imported keys and cross references by the referenced key (the
#: other side's names only break ties).
_FK_SIDE = ("fk_catalog_name", "fk_db_schema_name", "fk_table_name", "fk_key_name")
_PK_SIDE = ("pk_catalog_name", "pk_db_schema_name", "pk_table_name", "pk_key_name")
_EXPORTED_KEY_ORDER = (*_FK_SIDE, "key_sequence", *_PK_SIDE)
_IMPORTED_KEY_ORDER = (*_PK_SIDE, "key_sequence", *_FK_SIDE)


def _ordered(rows: list[dict[str, Any]], *, by: tuple[str, ...]) -> list[dict[str, Any]]:
    """``rows`` sorted by the columns ``by``, a NULL first."""
    return sorted(rows, key=lambda r: tuple((r[c] is not None, r[c]) for c in by))


#: The dense union Flight SQL defines for a ``GetSqlInfo`` value.
_SQL_INFO_VALUE = pa.dense_union([
    pa.field("string_value", pa.utf8()),
    pa.field("bool_value", pa.bool_()),
    pa.field("bigint_value", pa.int64()),
    pa.field("int32_bitmask", pa.int32()),
    pa.field("string_list", pa.list_(pa.utf8())),
    pa.field("int32_to_int32_list_map", pa.map_(pa.int32(), pa.list_(pa.int32()))),
])
_SCHEMA_GET_SQL_INFO = pa.schema([
    pa.field("info_name", pa.uint32(), nullable=False),
    pa.field("value", _SQL_INFO_VALUE, nullable=False),
])

_SCHEMA_GET_XDBC_TYPE_INFO = pa.schema([
    pa.field("type_name", pa.utf8()),
    pa.field("data_type", pa.int32()),
])


# --- the dependency-bearing handler container --------------------------------


class FlightHandlers:
    """Bundle of state the Flight SQL handlers need.

    Held by ``slayer.flight.server.FlightSqlServer`` once at startup; every
    RPC dispatch delegates here. Each call reads the relation catalog afresh.
    """

    def __init__(self, *, engine: SlayerQueryEngine) -> None:
        self._engine = engine
        # Each RPC's workflow ends by releasing the shared clients' idle local-file connections, so run one at a time.
        self._engine_lock = threading.Lock()

    # ----- helpers ----------------------------------------------------------

    def _read(self) -> Reading:
        """One snapshot of the relation catalog, through the engine's view of the store."""
        return self._run(read_store(self._engine.storage, engine=self._engine))

    # ----- catalog commands -------------------------------------------------

    def handle_get_catalogs(self) -> pa.Table:
        return pa.Table.from_pylist(
            [{"catalog_name": CATALOG_NAME}], schema=_SCHEMA_GET_CATALOGS,
        )

    def handle_get_db_schemas(self, cmd: "fsql_pb.CommandGetDbSchemas") -> pa.Table:  # NOSONAR(S1172) — required by dispatcher signature; the filter patterns are not applied
        rows = [
            {"catalog_name": CATALOG_NAME, "db_schema_name": sch.name}
            for sch in self._read().catalog.schemas
        ]
        return pa.Table.from_pylist(rows, schema=_SCHEMA_GET_DB_SCHEMAS)

    def handle_get_tables(self, cmd: "fsql_pb.CommandGetTables") -> pa.Table:
        """Every listed table; with ``include_schema`` each carries its Arrow schema, a measure's field marked."""
        rows = []
        for sch in self._read().catalog.schemas:
            for tbl in sch.tables:
                row: dict[str, Any] = {"catalog_name": CATALOG_NAME, "db_schema_name": sch.name,
                                       "table_name": tbl.name, "table_type": tbl.table_type}
                if cmd.include_schema:
                    row["table_schema"] = _serialise_schema(_table_schema(tbl))
                rows.append(row)
        schema = _SCHEMA_GET_TABLES_WITH_SCHEMA if cmd.include_schema else _SCHEMA_GET_TABLES
        return pa.Table.from_pylist(rows, schema=schema)

    def handle_get_table_types(self) -> pa.Table:
        return pa.Table.from_pylist(
            [{"table_type": t} for t in ("TABLE", "VIEW", "SEMANTIC_MODEL")],
            schema=_SCHEMA_GET_TABLE_TYPES,
        )

    # ----- stubbed (empty-but-well-typed) ----------------------------------

    def handle_get_primary_keys(self, cmd: "fsql_pb.CommandGetPrimaryKeys") -> pa.Table:  # pyright: ignore[reportAttributeAccessIssue] — generated protobuf class, no stubs
        """The primary key of table ``cmd.table``, a row per column in key order."""
        rows = [{"catalog_name": CATALOG_NAME, "db_schema_name": schema, "table_name": table.name,
                 "column_name": column, "key_sequence": position, "key_name": primary_key_name(table.name)}
                for schema, table in self._tables(cmd)
                if table.name == cmd.table for position, column in enumerate(table.primary_key, start=1)]
        return pa.Table.from_pylist(_ordered(rows, by=_PRIMARY_KEY_ORDER), schema=_SCHEMA_GET_PRIMARY_KEYS)

    def handle_get_exported_keys(self, cmd: "fsql_pb.CommandGetExportedKeys") -> pa.Table:  # pyright: ignore[reportAttributeAccessIssue] — generated protobuf class, no stubs
        """The foreign keys referencing table ``cmd.table``."""
        return self._keys(lambda row: _named(row, "pk", cmd), order=_EXPORTED_KEY_ORDER)

    def handle_get_imported_keys(self, cmd: "fsql_pb.CommandGetImportedKeys") -> pa.Table:  # pyright: ignore[reportAttributeAccessIssue] — generated protobuf class, no stubs
        """The foreign keys table ``cmd.table`` holds."""
        return self._keys(lambda row: _named(row, "fk", cmd), order=_IMPORTED_KEY_ORDER)

    def handle_get_cross_reference(self, cmd: "fsql_pb.CommandGetCrossReference") -> pa.Table:  # pyright: ignore[reportAttributeAccessIssue] — generated protobuf class, no stubs
        """The foreign keys table ``cmd.fk_table`` holds referencing table ``cmd.pk_table``."""
        pk = _KeyFilter(catalog=_optional(cmd, "pk_catalog"), db_schema=_optional(cmd, "pk_db_schema"), table=cmd.pk_table)
        fk = _KeyFilter(catalog=_optional(cmd, "fk_catalog"), db_schema=_optional(cmd, "fk_db_schema"), table=cmd.fk_table)
        return self._keys(lambda row: _named(row, "pk", pk) and _named(row, "fk", fk), order=_IMPORTED_KEY_ORDER)

    def _tables(self, cmd: Any) -> list[tuple[str, FacadeTable]]:
        """The listed tables of the schema ``cmd`` names, every one when it names none."""
        if _optional(cmd, "catalog") not in (None, CATALOG_NAME):
            return []
        schema = _optional(cmd, "db_schema")
        return [(s.name, t) for s in self._read().catalog.schemas if schema in (None, s.name) for t in s.tables]

    def _keys(self, keep: Callable[[dict[str, Any]], bool], *, order: tuple[str, ...]) -> pa.Table:
        """Each foreign key's rows ``keep`` keeps, a row per column pair, sorted by ``order``."""
        rows = []
        for schema in self._read().catalog.schemas:
            for table in schema.tables:
                for key in table.foreign_keys:
                    for position, (column, target) in enumerate(zip(key.columns, key.target_columns), start=1):
                        rows.append({
                            "pk_catalog_name": CATALOG_NAME, "pk_db_schema_name": key.target_schema,
                            "pk_table_name": key.target_table, "pk_column_name": target,
                            "fk_catalog_name": CATALOG_NAME, "fk_db_schema_name": schema.name,
                            "fk_table_name": table.name, "fk_column_name": column, "key_sequence": position,
                            "fk_key_name": key.name, "pk_key_name": key.target_key,
                            "update_rule": _NO_ACTION, "delete_rule": _NO_ACTION,
                        })
        return pa.Table.from_pylist(_ordered([r for r in rows if keep(r)], by=order), schema=_SCHEMA_GET_KEYS)

    def handle_get_xdbc_type_info(self) -> pa.Table:
        rows = [
            {"type_name": "VARCHAR", "data_type": 12},
            {"type_name": "BIGINT", "data_type": -5},
            {"type_name": "DOUBLE", "data_type": 8},
            {"type_name": "BOOLEAN", "data_type": 16},
            {"type_name": "DATE", "data_type": 91},
            {"type_name": "TIMESTAMP", "data_type": 93},
        ]
        return pa.Table.from_pylist(rows, schema=_SCHEMA_GET_XDBC_TYPE_INFO)

    def handle_get_sql_info(self) -> pa.Table:
        # SqlInfo enum values come straight from the FlightSql.proto spec.
        # We expose the minimum the spec recommends.
        names = pa.array([int(fsql_pb.SqlInfo.FLIGHT_SQL_SERVER_NAME), int(fsql_pb.SqlInfo.FLIGHT_SQL_SERVER_VERSION),
                          int(fsql_pb.SqlInfo.FLIGHT_SQL_SERVER_READ_ONLY)], type=pa.uint32())
        # One child array per union member: two strings, one boolean, the rest empty.
        children = [pa.array(["SLayer", _slayer.__version__]), pa.array([True]),
                    *(pa.array([], type=_SQL_INFO_VALUE.field(i).type) for i in range(2, _SQL_INFO_VALUE.num_fields))]
        value = pa.UnionArray.from_dense(pa.array([0, 0, 1], pa.int8()), pa.array([0, 1, 0], pa.int32()), children,
                                         [_SQL_INFO_VALUE.field(i).name for i in range(_SQL_INFO_VALUE.num_fields)])
        return pa.Table.from_arrays([names, value], schema=_SCHEMA_GET_SQL_INFO)

    # ----- statements (CommandStatementQuery + prepared) --------------------

    def get_flight_info_for_sql(self, descriptor: fl.FlightDescriptor, sql: str, *, handle: bytes | None = None,
                                conformance: str | None = None) -> fl.FlightInfo:
        """The schema of statement ``sql``, reading no database; the ticket carries ``handle`` (the statement's text
        when none is given) so ``do_get`` runs the same statement with the same values."""
        schema = self._schema(sql, conformance=conformance)
        ticket = fsql_pb.TicketStatementQuery()  # pyright: ignore[reportAttributeAccessIssue]
        ticket.statement_handle = handle if handle is not None else sql.encode("utf-8")
        endpoints = [fl.FlightEndpoint(fl.Ticket(_pack_any(ticket, "TicketStatementQuery")), [])]
        return fl.FlightInfo(schema, descriptor, endpoints, -1, -1)

    def do_get_for_sql(self, sql: str, *, values: Sequence[Any] | None = None,
                       conformance: str | None = None) -> fl.FlightDataStream:  # pyright: ignore[reportPrivateImportUsage]
        """Run statement ``sql``, ``values`` bound to its placeholders, and return the record-batch stream."""
        reading = self._read()
        result = self._translate(sql, reading)
        if isinstance(result, DataStatement):
            return fl.RecordBatchStream(self._execute(result.sql, reading, values=values, conformance=conformance))  # pyright: ignore[reportPrivateImportUsage]
        if isinstance(result, (ProbeResult, InfoSchemaResult, PgCatalogResult)):
            usage_reporting.record(surface="flight", token="probe")
            return fl.RecordBatchStream(row_batch_to_arrow(_fitted_batch(result.batch)))  # pyright: ignore[reportPrivateImportUsage]
        return fl.RecordBatchStream(pa.Table.from_pylist([]))  # a no-op  # pyright: ignore[reportPrivateImportUsage]

    def handle_create_prepared_statement(self, cmd: "fsql_pb.ActionCreatePreparedStatementRequest", *,  # pyright: ignore[reportAttributeAccessIssue]
                                         conformance: str | None = None) -> bytes:
        """The result schema and the parameter schema of ``cmd.query``; the handle is the statement's text."""
        sql = cmd.query
        response = fsql_pb.ActionCreatePreparedStatementResult()  # pyright: ignore[reportAttributeAccessIssue]
        response.prepared_statement_handle = sql.encode("utf-8")
        response.dataset_schema = _serialise_schema(self._schema(sql, conformance=conformance))
        response.parameter_schema = _serialise_schema(self._parameter_schema(sql, conformance=conformance))
        # The do_action response body is an ``Any``-wrapped message, per the Flight SQL spec.
        return _pack_any(response, "ActionCreatePreparedStatementResult")

    def handle_bind(self, handle: bytes, row: pa.Table, *, conformance: str | None = None) -> bytes:
        """Bind the one row of ``row`` to the statement of ``handle``: a serialised ``DoPutPreparedStatementResult``
        whose handle carries the statement with those values. Nothing is kept here."""
        sql = read_handle(handle).sql
        if row.num_rows != 1:
            raise ValueError(f"one row is bound at a time; the bind carries {row.num_rows} rows")
        wanted = len(self._parameter_schema(sql, conformance=conformance))
        if row.num_columns != wanted:
            raise ValueError(f"the statement has {wanted} parameter{'' if wanted == 1 else 's'}, the bound row holds "
                             f"{row.num_columns} values")
        result = fsql_pb.DoPutPreparedStatementResult()  # pyright: ignore[reportAttributeAccessIssue]
        result.prepared_statement_handle = bound_handle(sql, row)
        return result.SerializeToString()

    def handle_close_prepared_statement(
        self,
        cmd: "fsql_pb.ActionClosePreparedStatementRequest",  # NOSONAR(S1172) — Flight SQL spec parameter; stateless no-op, kept for dispatcher signature  # pyright: ignore[reportAttributeAccessIssue]
    ) -> None:
        """No-op: a handle carries its statement, so nothing is held to free."""
        return None

    # ----- private helpers --------------------------------------------------

    def _run(self, workflow: Coroutine[Any, Any, _T]) -> _T:
        with self._engine_lock:
            return self._engine.run_sync(workflow)

    @staticmethod
    def _translate(sql: str, reading: Reading, *, parameters: Sequence[Any] | None = None):
        return translate(sql, reading.catalog, parameters=parameters, catalog_sql_executor=lambda: executor_for(
            reading.catalog, CATALOG_NAME, type_names=datatype_to_jdbc, strict=True))

    def _schema(self, sql: str, *, conformance: str | None) -> pa.Schema:
        """The schema of ``sql``'s result: a data statement's typed output columns, else the wire's own answer's."""
        reading = self._read()
        result = self._translate(sql, reading)
        if isinstance(result, DataStatement):
            return self._described(result.sql, reading, conformance=conformance)
        if isinstance(result, (ProbeResult, InfoSchemaResult, PgCatalogResult)):
            return row_batch_to_arrow(_fitted_batch(result.batch)).schema
        return pa.schema([])  # a no-op

    def _parameter_schema(self, sql: str, *, conformance: str | None) -> pa.Schema:
        """One field per placeholder of a data statement, in order, typed as the statement types it (else text)."""
        reading = self._read()
        if not isinstance(self._translate(sql, reading), DataStatement):
            return pa.schema([])
        types = self._run(describe_slayer_sql_parameters(
            self._engine, sql, data_source=None, conformance=_conformance(conformance), catalog=reading.snapshot))
        return pa.schema([_field(str(number), datatype) for number, datatype in enumerate(types, start=1)])

    @otel.request(surface="flight", token="query")
    def _described(self, sql: str, reading: Reading, *, conformance: str | None) -> pa.Schema:
        columns = self._run(describe_slayer_sql(
            self._engine, sql, data_source=None, conformance=_conformance(conformance), catalog=reading.snapshot))
        return pa.schema([_field(c.name, c.datatype, measure=c.measure) for c in columns])

    @otel.request(surface="flight", token="query")
    def _execute(self, sql: str, reading: Reading, *, values: Sequence[Any] | None,
                 conformance: str | None) -> pa.Table:
        """Run data statement ``sql`` as SLayer SQL; each cell is fitted to its column's Arrow type."""
        with usage_reporting.counting(surface="flight", token="query"):
            response = self._run(execute_slayer_sql(
                self._engine, sql, variables=None, parameters=values, dry_run=False, explain=False, data_source=None,
                conformance=_conformance(conformance), catalog=reading.snapshot,
                observe=usage_reporting.observe_query))
        usage_reporting.observe_executed(response)
        types = [response.column_types.get(name) for name in response.columns]
        schema = pa.schema([_field(name, datatype, measure=name in response.measure_columns)
                            for name, datatype in zip(response.columns, types)])
        columns = [pa.array([_arrow_cell(row.get(name), datatype, column=name) for row in response.data],
                            type=field.type)
                   for name, datatype, field in zip(response.columns, types, schema)]
        return pa.Table.from_arrays(columns, schema=schema)


def _conformance(value: str | None) -> str:
    """The conformance a call's header selects, a deprecated spelling logged; raises ``UnknownConformanceError``
    naming ``slayer`` and ``ossie``."""
    if value is None:
        return DEFAULT_CONFORMANCE
    choice = conformance_choice(value)
    deprecated = deprecation_text(choice)
    if deprecated is not None:
        logger.warning("Flight SQL header x-slayer-conformance: %s", deprecated)
    return choice.conformance.value


# --- top-level dispatch -------------------------------------------------------


def decode_command(buf: bytes) -> tuple[str, object]:
    """Public re-export for tests / the server."""
    return _decode_any(buf)


def decode_ticket(buf: bytes) -> tuple[str, object]:
    """Tickets are also Any-wrapped (TicketStatementQuery / CommandPreparedStatementQuery)."""
    return _decode_any(buf)


__all__ = [
    "FlightHandlers",
    "Statement",
    "bound_handle",
    "decode_command",
    "decode_ticket",
    "read_handle",
]
