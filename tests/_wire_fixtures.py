"""Upstream's scott model on DuckDB behind in-process Postgres-wire and Flight SQL servers, and the clients that
read them: psycopg, and pyarrow Flight speaking the Flight SQL messages."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Generator, Iterator, Sequence
from pathlib import Path
from typing import Any, LiteralString, cast

import psycopg
import pyarrow as pa
import pyarrow.flight as fl
import pytest
from google.protobuf.any_pb2 import Any as PbAny
from psycopg import generators, pq

from slayer.core.models import SlayerDataset
from slayer.core.policy import SessionPolicy
from slayer.flight import _flight_sql_pb2 as fsql_pb
from tests._dev2172_fixtures import FacadeStore, PgResult, Servers, serve
from tests._ossie_gate_fixtures import QUERY_DS, Table, file_provider, query_engine, query_fixture
from tests._slayer_sql_fixtures import OSSIE_L2, SLAYER

#: The schema scott's relations are advertised under.
MODEL = "scott_model"
EMP_FIELDS = ("empno", "ename", "job", "mgr", "hiredate", "sal", "comm", "deptno")
EMP_MEASURES = ("sum_sal", "avg_sal", "emp_count", "comm_count", "sum_comm", "avg_comm")
SCOTT_TABLES = ("emp", "dept", "salgrade", "pet", "bonus")
CONFORMANCE_HEADER = "x-slayer-conformance"
TYPE_NAME_KEY = b"ARROW:FLIGHT:SQL:TYPE_NAME"
REMARKS_KEY = b"ARROW:FLIGHT:SQL:REMARKS"


# --------------------------------------------------------------------------- #
# The served store
# --------------------------------------------------------------------------- #
def scott_store(base: Path, *, tables: Sequence[Table] = (), documents: Sequence[str] = (),
                datasets: Sequence[SlayerDataset] = ()) -> FacadeStore:
    """The scott model stored over a seeded DuckDB file, plus ``tables``, ``documents`` and ``datasets``."""
    seeded = {(t.schema_name, t.name): t for t in (*query_fixture(), *tables)}
    provider = file_provider("duckdb", base / "db", list(seeded.values()))

    async def build() -> FacadeStore:
        async with query_engine(provider, base / "engine", documents=documents, datasets=datasets) as engine:
            datasource = await engine.storage.get_datasource(QUERY_DS)
            assert datasource is not None
            return FacadeStore(storage=cast(Any, engine.storage).inner, datasource=datasource)

    return asyncio.run(build())


@contextlib.contextmanager
def scott_servers(base: Path, *, policy: SessionPolicy | None = None, **store: Any) -> Generator[Servers]:
    with serve(scott_store(base, **store), policy=policy) as running:
        yield running


def scott_wire_fixture() -> Any:
    """Module fixture ``servers``: both wire servers over the scott model."""

    @pytest.fixture(scope="module", name="servers")
    def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
        with scott_servers(tmp_path_factory.mktemp("scott_wire")) as running:
            yield running

    return servers


# --------------------------------------------------------------------------- #
# Postgres wire (psycopg)
# --------------------------------------------------------------------------- #
def conformance_options(conformance: str) -> str | None:
    return None if conformance == SLAYER else f"-c slayer.conformance={conformance}"


@contextlib.contextmanager
def pg_connect(port: int, *, conformance: str = SLAYER, options: str | None = None,
               dbname: str = QUERY_DS) -> Generator[psycopg.Connection[tuple[Any, ...]]]:
    """An autocommit psycopg connection; ``conformance`` is sent as a startup option."""
    extra: dict[str, Any] = {"options": options or conformance_options(conformance)}
    with psycopg.connect(host="127.0.0.1", port=port, user="u", dbname=dbname, autocommit=True,
                         **{k: v for k, v in extra.items() if v is not None}) as connection:
        yield connection


def _result(cursor: psycopg.Cursor[tuple[Any, ...]]) -> PgResult:
    described = cursor.description or []
    return PgResult(columns=[d.name for d in described], type_codes=[d.type_code for d in described],
                    rows=list(cursor.fetchall()) if cursor.description is not None else [])


def pg_run(port: int, sql: str, params: Sequence[Any] | None = None, *, conformance: str = SLAYER,
           dbname: str = QUERY_DS) -> PgResult:
    """``sql`` over the extended protocol when ``params`` is given (``$N`` placeholders, server-side binding), else
    as a simple query."""
    with pg_connect(port, conformance=conformance, dbname=dbname) as connection:
        if params is None:
            return _result(connection.execute(cast(LiteralString, sql)))
        with psycopg.RawCursor(connection) as cursor:
            return _result(cursor.execute(cast(LiteralString, sql), list(params), prepare=True))


def pg_error(port: int, sql: str, params: Sequence[Any] | None = None, *, conformance: str = SLAYER) -> psycopg.Error:
    """The error ``sql`` fails with; ``.sqlstate`` and ``.diag.message_primary`` carry what the server sent."""
    with pytest.raises(psycopg.Error) as raised:
        pg_run(port, sql, params, conformance=conformance)
    return raised.value


class Described(PgResult):
    """A prepared statement's ``Describe``: parameter type OIDs, then the row description (no rows)."""

    param_oids: list[int]


def _checked(connection: psycopg.Connection[tuple[Any, ...]]) -> Any:
    """The one result of the request just sent; a server error is raised with its SQLSTATE."""
    (result,) = connection.wait(generators.execute(connection.pgconn))
    if result.status != pq.ExecStatus.COMMAND_OK:
        raise psycopg.errors.error_from_result(result, encoding="utf-8")
    return result


def pg_describe(port: int, sql: str, *, declared: Sequence[int] = (), conformance: str = SLAYER) -> Described:
    """``Parse`` + ``Describe`` of ``sql`` with no value bound; a failure raises the server's error."""
    with pg_connect(port, conformance=conformance) as connection:
        pgconn = connection.pgconn
        pgconn.send_prepare(b"s", sql.encode(), list(declared) or None)
        _checked(connection)
        pgconn.send_describe_prepared(b"s")
        info = _checked(connection)
        return Described(
            param_oids=[info.param_type(i) for i in range(info.nparams)],
            columns=[(info.fname(i) or b"").decode() for i in range(info.nfields)],
            type_codes=[info.ftype(i) for i in range(info.nfields)], rows=[])


# --------------------------------------------------------------------------- #
# Flight SQL (pyarrow Flight)
# --------------------------------------------------------------------------- #
def _any(message: Any, suffix: str) -> bytes:
    wrapped = PbAny()
    wrapped.type_url = f"type.googleapis.com/arrow.flight.protocol.sql.{suffix}"
    wrapped.value = message.SerializeToString()
    return wrapped.SerializeToString()


def _descriptor(message: Any, suffix: str) -> fl.FlightDescriptor:  # pyright: ignore[reportPrivateImportUsage]
    return fl.FlightDescriptor.for_command(_any(message, suffix))  # pyright: ignore[reportPrivateImportUsage]


def _options(conformance: str) -> fl.FlightCallOptions:  # pyright: ignore[reportPrivateImportUsage]
    headers = [] if conformance == SLAYER else [(CONFORMANCE_HEADER.encode(), conformance.encode())]
    return fl.FlightCallOptions(headers=headers)  # pyright: ignore[reportPrivateImportUsage]


@contextlib.contextmanager
def flight_client(port: int) -> Generator[fl.FlightClient]:  # pyright: ignore[reportPrivateImportUsage]
    client = fl.FlightClient(f"grpc://127.0.0.1:{port}")  # pyright: ignore[reportPrivateImportUsage]
    try:
        yield client
    finally:
        client.close()


def _statement(sql: str) -> fl.FlightDescriptor:  # pyright: ignore[reportPrivateImportUsage]
    command = fsql_pb.CommandStatementQuery()  # pyright: ignore[reportAttributeAccessIssue]
    command.query = sql
    return _descriptor(command, "CommandStatementQuery")


def flight_run(port: int, sql: str, *, conformance: str = SLAYER) -> pa.Table:
    """``sql`` as a ``CommandStatementQuery``; the header carries a non-default conformance on each call."""
    with flight_client(port) as client:
        options = _options(conformance)
        info = client.get_flight_info(_statement(sql), options)
        return client.do_get(info.endpoints[0].ticket, options).read_all()


def flight_schema(port: int, sql: str, *, conformance: str = SLAYER) -> pa.Schema:
    """The schema ``GetFlightInfo`` reports for ``sql``, nothing fetched."""
    with flight_client(port) as client:
        return client.get_flight_info(_statement(sql), _options(conformance)).schema


def flight_rows(table: pa.Table) -> list[tuple[Any, ...]]:
    return [tuple(row[name] for name in table.column_names) for row in table.to_pylist()]


class Prepared:
    """A Flight SQL prepared statement: its handle and the two schemas ``CreatePreparedStatement`` returned."""

    def __init__(self, port: int, sql: str, *, conformance: str = SLAYER) -> None:
        self.port = port
        self.conformance = conformance
        request = fsql_pb.ActionCreatePreparedStatementRequest()  # pyright: ignore[reportAttributeAccessIssue]
        request.query = sql
        action = fl.Action("CreatePreparedStatement",  # pyright: ignore[reportPrivateImportUsage]
                           _any(request, "ActionCreatePreparedStatementRequest"))
        with flight_client(port) as client:
            (reply,) = list(client.do_action(action, _options(conformance)))
        wrapped = PbAny()
        wrapped.ParseFromString(reply.body.to_pybytes())
        result = fsql_pb.ActionCreatePreparedStatementResult()  # pyright: ignore[reportAttributeAccessIssue]
        result.ParseFromString(wrapped.value)
        self.handle: bytes = result.prepared_statement_handle
        self.result_schema = _read_schema(result.dataset_schema)
        self.parameter_schema = _read_schema(result.parameter_schema)

    def _command(self, handle: bytes) -> fl.FlightDescriptor:  # pyright: ignore[reportPrivateImportUsage]
        command = fsql_pb.CommandPreparedStatementQuery()  # pyright: ignore[reportAttributeAccessIssue]
        command.prepared_statement_handle = handle
        return _descriptor(command, "CommandPreparedStatementQuery")

    def bind(self, rows: pa.Table) -> bytes:
        """``DoPut`` of ``rows`` (one per bound row); returns the handle that carries the values."""
        with flight_client(self.port) as client:
            writer, reader = client.do_put(self._command(self.handle), rows.schema, _options(self.conformance))
            writer.write_table(rows)
            writer.done_writing()
            reply = reader.read()
            writer.close()
        result = fsql_pb.DoPutPreparedStatementResult()  # pyright: ignore[reportAttributeAccessIssue]
        result.ParseFromString(reply.to_pybytes())
        assert result.HasField("prepared_statement_handle"), "the bind returned no handle"
        return result.prepared_statement_handle

    def execute(self, handle: bytes | None = None) -> pa.Table:
        """``GetFlightInfo`` + ``DoGet`` of ``handle`` (the unbound statement when None)."""
        with flight_client(self.port) as client:
            options = _options(self.conformance)
            info = client.get_flight_info(self._command(self.handle if handle is None else handle), options)
            return client.do_get(info.endpoints[0].ticket, options).read_all()

    def run(self, *values: Any) -> pa.Table:
        """Bind one row of ``values`` (types taken from the parameter schema) and execute."""
        fields = list(self.parameter_schema)
        assert len(fields) == len(values), f"{len(fields)} parameters, {len(values)} values"
        row = pa.table([pa.array([v], type=f.type) for f, v in zip(fields, values)],
                       names=[f.name for f in fields])
        return self.execute(self.bind(row))


def _read_schema(buffer: bytes) -> pa.Schema:
    return pa.ipc.read_schema(pa.py_buffer(buffer)) if buffer else pa.schema([])


def _catalog(port: int, message: Any, suffix: str) -> list[dict[str, Any]]:
    with flight_client(port) as client:
        info = client.get_flight_info(_descriptor(message, suffix))
        return client.do_get(info.endpoints[0].ticket).read_all().to_pylist()


def flight_schemas(port: int) -> list[str]:
    """``GetDbSchemas``: the schema names."""
    rows = _catalog(port, fsql_pb.CommandGetDbSchemas(), "CommandGetDbSchemas")  # pyright: ignore[reportAttributeAccessIssue]
    return [r["db_schema_name"] for r in rows]


def flight_tables(port: int) -> dict[tuple[str, str], pa.Schema]:
    """``GetTables(include_schema)``: (schema, table) → the table's advertised Arrow schema."""
    command = fsql_pb.CommandGetTables()  # pyright: ignore[reportAttributeAccessIssue]
    command.include_schema = True
    return {(r["db_schema_name"], r["table_name"]): _read_schema(r.get("table_schema") or b"")
            for r in _catalog(port, command, "CommandGetTables")}


def field_metadata(field: pa.Field, key: bytes) -> str | None:
    value = (field.metadata or {}).get(key)
    return value.decode() if value is not None else None


__all__ = ["OSSIE_L2", "SLAYER", "Servers"]
