"""``FlightSqlServer`` — the FlightServerBase subclass that ties everything together.

Decodes each incoming Flight SQL command from ``descriptor.cmd`` / ticket
bytes / ``action.body``, dispatches to ``FlightHandlers``, and serialises
the response into the right wire shape. Authentication is enforced by
the ``BearerTokenMiddlewareFactory`` registered at construction; the
``x-slayer-conformance`` header of a call selects its conformance.
"""

from __future__ import annotations

import logging
from pathlib import Path
from collections.abc import Iterator
from typing import Protocol

import pyarrow as pa
import pyarrow.flight as fl
from google.protobuf.any_pb2 import Any as PbAny

from slayer.core.errors import SlayerError
from slayer.facade.errors import TranslationError
from slayer.flight import _flight_sql_pb2 as fsql_pb
from slayer.flight.auth import (
    BearerTokenMiddlewareFactory,
    ConformanceMiddlewareFactory,
    validate_bind_address,
    validate_tls_pair,
)
from slayer.flight.handlers import (
    FlightHandlers,
    _TYPE_URL_PREFIX,
    decode_command,
    decode_ticket,
    read_handle,
)

logger = logging.getLogger(__name__)


class _ActionBody(Protocol):
    def to_pybytes(self) -> bytes: ...


class FlightAction(Protocol):
    """The members of a ``pyarrow.flight.Action`` (untyped extension class) the servers read."""

    @property
    def type(self) -> str: ...

    @property
    def body(self) -> _ActionBody | None: ...


_ACTION_CREATE_PREPARED = "CreatePreparedStatement"
_ACTION_CLOSE_PREPARED = "ClosePreparedStatement"


def _parse_action_body(body_bytes: bytes, msg_cls: type):
    """Decode a do_action body, transparently unwrapping an ``Any`` wrapper.

    The Apache flight-sql-jdbc-driver sends every action body wrapped in a
    ``google.protobuf.Any`` whose ``type_url`` points at the action class
    (per the Flight SQL spec); pyarrow-flight's Python client sends the
    raw protobuf bytes without an ``Any`` wrapper. We try to parse as
    Any first and look for the Flight SQL type-URL prefix — if present,
    use the Any-wrapped decode; otherwise treat as raw.
    """
    probe = PbAny()
    try:
        probe.ParseFromString(body_bytes)
        if probe.type_url.startswith(_TYPE_URL_PREFIX):
            type_url, decoded = decode_command(body_bytes)
            if not isinstance(decoded, msg_cls):
                raise fl.FlightServerError(
                    f"Expected action body type {msg_cls.__name__!r}, got "
                    f"{type_url!r}"
                )
            return decoded
    except Exception:
        pass

    msg = msg_cls()
    msg.ParseFromString(body_bytes)
    return msg


def _translation_error_to_flight(exc: TranslationError) -> fl.FlightServerError:
    """A statement the wire itself refuses (a write, a failing catalog query) as a Flight error."""
    # Clients often swallow the failed statement; log it server-side, as the Postgres facade does.
    logger.warning("flight: cannot answer the statement: %s", exc)
    return fl.FlightServerError(str(exc))


def _refusal_to_flight(exc: SlayerError) -> pa.ArrowInvalid:
    """A statement SLayer refuses as ``INVALID_ARGUMENT`` carrying its message alone, never its traceback."""
    logger.warning("flight: refused the statement: %s", exc)
    return pa.ArrowInvalid(str(exc))


_CONFORMANCE_MIDDLEWARE = "conformance"


def _conformance(context: fl.ServerCallContext) -> str | None:  # pyright: ignore[reportPrivateImportUsage]
    """The conformance the call's header asks for, as written; ``None`` when it sends none."""
    held = context.get_middleware(_CONFORMANCE_MIDDLEWARE)
    return held.conformance if held is not None else None


class FlightSqlServer(fl.FlightServerBase):
    """Pyarrow Flight server implementing the Flight SQL protocol for SLayer.

    Construct with a pre-built ``FlightHandlers``; the server stays thin
    and protocol-focused — all real logic lives in handlers, translator,
    and catalog.
    """

    def __init__(
        self,
        *,
        location: str,
        handlers: FlightHandlers,
        token: str | None = None,
        tls_cert: str | None = None,
        tls_key: str | None = None,
    ) -> None:
        tls_certificates = []
        if tls_cert is not None and tls_key is not None:
            cert_bytes = Path(tls_cert).read_bytes()
            key_bytes = Path(tls_key).read_bytes()
            tls_certificates = [(cert_bytes, key_bytes)]
        middleware = {"auth": BearerTokenMiddlewareFactory(token=token),
                      _CONFORMANCE_MIDDLEWARE: ConformanceMiddlewareFactory()}
        super().__init__(
            location=location,
            tls_certificates=tls_certificates,
            middleware=middleware,
        )
        self._handlers = handlers

    # ----- get_flight_info dispatch -----------------------------------------

    def get_flight_info(
        self, context: fl.ServerCallContext, descriptor: fl.FlightDescriptor,
    ) -> fl.FlightInfo:
        type_url, msg = decode_command(descriptor.command)
        try:
            return self._dispatch_get_flight_info(descriptor, type_url, msg, conformance=_conformance(context))
        except TranslationError as exc:
            raise _translation_error_to_flight(exc) from exc
        except SlayerError as exc:
            raise _refusal_to_flight(exc) from None

    def _dispatch_get_flight_info(
        self,
        descriptor: fl.FlightDescriptor,
        type_url: str,
        msg: object,
        *,
        conformance: str | None,
    ) -> fl.FlightInfo:
        h = self._handlers
        suffix = type_url.removeprefix(_TYPE_URL_PREFIX)
        if suffix == "CommandStatementQuery":
            sql: str = msg.query  # type: ignore[attr-defined]
            return h.get_flight_info_for_sql(descriptor, sql, conformance=conformance)
        if suffix == "CommandPreparedStatementQuery":
            handle: bytes = msg.prepared_statement_handle  # type: ignore[attr-defined]
            return h.get_flight_info_for_sql(descriptor, read_handle(handle).sql, handle=handle,
                                             conformance=conformance)
        if suffix == "CommandGetCatalogs":
            return self._catalog_flight_info(descriptor, h.handle_get_catalogs())
        if suffix == "CommandGetDbSchemas":
            return self._catalog_flight_info(
                descriptor, h.handle_get_db_schemas(msg),  # type: ignore[arg-type]
            )
        if suffix == "CommandGetTables":
            return self._catalog_flight_info(
                descriptor, h.handle_get_tables(msg),  # type: ignore[arg-type]
            )
        if suffix == "CommandGetTableTypes":
            return self._catalog_flight_info(descriptor, h.handle_get_table_types())
        if suffix == "CommandGetPrimaryKeys":
            return self._catalog_flight_info(descriptor, h.handle_get_primary_keys(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetExportedKeys":
            return self._catalog_flight_info(descriptor, h.handle_get_exported_keys(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetImportedKeys":
            return self._catalog_flight_info(descriptor, h.handle_get_imported_keys(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetCrossReference":
            return self._catalog_flight_info(descriptor, h.handle_get_cross_reference(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetXdbcTypeInfo":
            return self._catalog_flight_info(descriptor, h.handle_get_xdbc_type_info())
        if suffix == "CommandGetSqlInfo":
            return self._catalog_flight_info(descriptor, h.handle_get_sql_info())
        raise fl.FlightServerError(f"Unhandled Flight SQL command: {suffix}")

    @staticmethod
    def _catalog_flight_info(
        descriptor: fl.FlightDescriptor, table,
    ) -> fl.FlightInfo:
        """Build a FlightInfo for a catalog command whose ticket re-packs
        the original descriptor.cmd bytes (so ``do_get`` knows what to
        serve)."""
        ticket = fl.Ticket(descriptor.command)
        endpoints = [fl.FlightEndpoint(ticket, [])]
        return fl.FlightInfo(table.schema, descriptor, endpoints, -1, -1)

    # ----- do_get dispatch ---------------------------------------------------

    def do_get(self, context: fl.ServerCallContext, ticket: fl.Ticket):
        type_url, msg = decode_ticket(ticket.ticket)
        try:
            return self._dispatch_do_get(type_url, msg, conformance=_conformance(context))
        except TranslationError as exc:
            raise _translation_error_to_flight(exc) from exc
        except SlayerError as exc:
            raise _refusal_to_flight(exc) from None

    def _dispatch_do_get(self, type_url: str, msg: object, *, conformance: str | None):
        h = self._handlers
        suffix = type_url.removeprefix(_TYPE_URL_PREFIX)
        if suffix in ("TicketStatementQuery", "CommandPreparedStatementQuery"):
            handle: bytes = (msg.statement_handle if suffix == "TicketStatementQuery"  # type: ignore[attr-defined]
                             else msg.prepared_statement_handle)  # type: ignore[attr-defined]
            statement = read_handle(handle)
            return h.do_get_for_sql(statement.sql, values=statement.values, conformance=conformance)
        # Catalog commands — the ticket bytes ARE the original descriptor.cmd,
        # so we dispatch the same way we did in get_flight_info.
        if suffix == "CommandGetCatalogs":
            return fl.RecordBatchStream(h.handle_get_catalogs())
        if suffix == "CommandGetDbSchemas":
            return fl.RecordBatchStream(h.handle_get_db_schemas(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetTables":
            return fl.RecordBatchStream(h.handle_get_tables(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetTableTypes":
            return fl.RecordBatchStream(h.handle_get_table_types())
        if suffix == "CommandGetPrimaryKeys":
            return fl.RecordBatchStream(h.handle_get_primary_keys(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetExportedKeys":
            return fl.RecordBatchStream(h.handle_get_exported_keys(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetImportedKeys":
            return fl.RecordBatchStream(h.handle_get_imported_keys(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetCrossReference":
            return fl.RecordBatchStream(h.handle_get_cross_reference(msg))  # type: ignore[arg-type]
        if suffix == "CommandGetXdbcTypeInfo":
            return fl.RecordBatchStream(h.handle_get_xdbc_type_info())
        if suffix == "CommandGetSqlInfo":
            return fl.RecordBatchStream(h.handle_get_sql_info())
        raise fl.FlightServerError(f"Unhandled ticket type: {suffix}")

    # ----- do_put: binding a prepared statement's parameters -------------------

    def do_put(
        self, context: fl.ServerCallContext, descriptor: fl.FlightDescriptor, reader: fl.MetadataRecordBatchReader,  # pyright: ignore[reportPrivateImportUsage]
        writer: fl.FlightMetadataWriter,  # pyright: ignore[reportPrivateImportUsage]
    ) -> None:
        type_url, msg = decode_command(descriptor.command)
        if type_url.removeprefix(_TYPE_URL_PREFIX) != "CommandPreparedStatementQuery":
            raise fl.FlightServerError(f"Unhandled Flight SQL put: {type_url}")  # pyright: ignore[reportPrivateImportUsage]
        handle: bytes = msg.prepared_statement_handle  # type: ignore[attr-defined]
        try:
            bound = self._handlers.handle_bind(handle, reader.read_all(), conformance=_conformance(context))
        except TranslationError as exc:
            raise _translation_error_to_flight(exc) from exc
        except SlayerError as exc:
            raise _refusal_to_flight(exc) from None
        writer.write(pa.py_buffer(bound))

    # ----- do_action dispatch ------------------------------------------------

    def list_actions(
        self, context: fl.ServerCallContext,  # pyright: ignore[reportPrivateImportUsage]
    ) -> list[fl.ActionType]:
        return [
            fl.ActionType(_ACTION_CREATE_PREPARED,
                          "Create a prepared statement from a SQL string"),
            fl.ActionType(_ACTION_CLOSE_PREPARED,
                          "Close a prepared statement (no-op; server is stateless)"),
        ]

    def do_action(
        self, context: fl.ServerCallContext, action: FlightAction,
    ) -> Iterator[fl.Result]:
        action_type = action.type
        body_bytes = action.body.to_pybytes() if action.body is not None else b""
        try:
            if action_type == _ACTION_CREATE_PREPARED:
                cmd = _parse_action_body(
                    body_bytes, fsql_pb.ActionCreatePreparedStatementRequest,
                )
                response_bytes = self._handlers.handle_create_prepared_statement(
                    cmd, conformance=_conformance(context))
                yield fl.Result(response_bytes)
                return
            if action_type == _ACTION_CLOSE_PREPARED:
                cmd = _parse_action_body(
                    body_bytes, fsql_pb.ActionClosePreparedStatementRequest,
                )
                self._handlers.handle_close_prepared_statement(cmd)
                return
        except TranslationError as exc:
            raise _translation_error_to_flight(exc) from exc
        except SlayerError as exc:
            raise _refusal_to_flight(exc) from None
        raise fl.FlightServerError(f"Unsupported action type: {action_type!r}")


def build_server(
    *,
    host: str,
    port: int,
    handlers: FlightHandlers,
    token: str | None = None,
    tls_cert: str | None = None,
    tls_key: str | None = None,
) -> FlightSqlServer:
    """Factory wrapping ``FlightSqlServer`` with startup-time validation.

    Verifies the bind-address / token combination and the TLS pair before
    instantiating the server (§4.3 / §4.4 / §7.1).
    """
    validate_bind_address(host=host, token=token)
    validate_tls_pair(cert=tls_cert, key=tls_key)
    scheme = "grpc+tls" if tls_cert is not None else "grpc"
    location = f"{scheme}://{host}:{port}"
    return FlightSqlServer(
        location=location, handlers=handlers, token=token,
        tls_cert=tls_cert, tls_key=tls_key,
    )
