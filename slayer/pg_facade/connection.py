"""Per-connection Postgres-protocol state machine.

One :class:`PgConnection` per accepted TCP connection. ``run()`` drives the
session: startup (SSLRequest / CancelRequest / protocol v3), cleartext-password
auth, the ParameterStatus burst, then the simple- and extended-query message loops.

Read-only. A statement is routed by the shared ``slayer.facade`` translator: the
connection answers probes, no-ops and catalog queries itself and refuses writes;
every other statement is a SLayer SQL statement, run through the engine as the
text the client sent, its bound values handed over as values. A per-connection
transaction-status flag (``I``/``T``/``E``) is reported on every ReadyForQuery.
"""

from __future__ import annotations

import asyncio
import logging
import struct
import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import Any, cast

import sqlglot.expressions as exp
from pydantic import BaseModel, ConfigDict
from sqlglot.expressions.core import Expression
from sqlglot.expressions.datatypes import DType
from sqlglot.optimizer.scope import traverse_scope

from slayer import otel, usage_reporting
from slayer.core import probes as core_probes
from slayer.core import timing
from slayer.core.enums import DataType
from slayer.core.warnings import ReadAsWarning
from slayer.engine.query_engine import ClientFactory, SlayerQueryEngine
from slayer.engine.slayer_sql import describe_slayer_sql, describe_slayer_sql_parameters, execute_slayer_sql
from slayer.lang import deprecated_setting
from slayer.facade.catalog import FacadeCatalog, RelationSnapshot, read_store
from slayer.facade.catalog_sql import build_catalog_relations, executor_for
from slayer.facade.errors import TranslationError
from slayer.facade.probe_queries import match_probe as facade_match_probe
from slayer.facade.rows import RowBatch
from slayer.facade.statements import (
    CONFORMANCE_SETTING,
    DEFAULT_CONFORMANCE,
    PUBLIC_SCHEMA,
    SQLSTATE_DEPRECATED_FEATURE,
    SQLSTATE_INVALID_PARAMETER_VALUE,
    check_session_default,
    conformance_choice,
    deprecation_text,
    is_session_default,
    refusal_sqlstate,
    session_defaults,
    split_statements,
    startup_settings,
)
from slayer.facade.translator import (
    DataStatement,
    InfoSchemaResult,
    NoOpResult,
    PgCatalogResult,
    ProbeResult,
    ResetSettingOp,
    Routed,
    SetSettingOp,
    route,
    translate,
)
from slayer.pg_facade import protocol as proto
from slayer.pg_facade.auth import Authenticator, StaticTokenAuthenticator
from slayer.pg_facade.identity import parameter_status_defaults, version_string
from slayer.pg_facade.probes import (
    SESSION_SETTING_SEED,
    SHOW_ALIASES,
    match_pg_probe_with_mutation,
)
from slayer.pg_facade.types import (
    datatype_to_oid,
    is_text_oid,
    oid_to_datatype,
    pg_type_oid,
    value_from_binary,
    value_from_text,
    value_to_binary,
    value_to_text,
)
from slayer.storage.base import StorageBackend
from slayer.storage.engine_view import EngineStorage

logger = logging.getLogger(__name__)

_BACKEND_PID = 1
_BACKEND_SECRET = 0

# Fallback logical-database name (``current_database()`` / ``table_catalog``)
# when the client sends no ``database`` startup parameter.
DEFAULT_DATABASE = "slayer"

# Per-connection scoping seams: resolve a storage from the authenticated
# principal, and an engine from that storage.
StorageProvider = Callable[[object], Awaitable[object]]
EngineFactory = Callable[[object], object]


def _default_engine_factory(storage: object, *, client_factory: "ClientFactory | None" = None) -> object:
    return SlayerQueryEngine(storage=cast(StorageBackend, storage), client_factory=client_factory)


def _engine_view_of(*, engine: object, storage: object) -> object:
    """``engine``'s storage view when it wraps ``storage`` (it refines stored datasets through the engine), else ``storage``."""
    view = getattr(engine, "storage", None)
    if isinstance(view, EngineStorage) and (view is storage or view.inner is storage):
        return view
    return storage


# GUC_REPORT-class settings. After a successful SET / set_config /
# RESET of one of these, the server pushes a ``ParameterStatus`` message so
# drivers (asyncpg, pgjdbc, c3p0, …) see the new value out-of-band. The
# lowercase key maps to the canonical Postgres wire-case name — real
# Postgres emits ``DateStyle`` / ``TimeZone`` / ``IntervalStyle`` in
# camel-case on the wire even though SQL identifiers are case-insensitive.
# ``integer_datetimes``, ``is_superuser``, ``in_hot_standby``,
# ``default_transaction_read_only`` are GUC_REPORT in real Postgres too but
# the facade doesn't expose them as settable, so we don't list them here.
_GUC_REPORT_NAMES: dict[str, str] = {
    "application_name": "application_name",
    "client_encoding": "client_encoding",
    "datestyle": "DateStyle",
    "intervalstyle": "IntervalStyle",
    "server_encoding": "server_encoding",
    "server_version": "server_version",
    "session_authorization": "session_authorization",
    "standard_conforming_strings": "standard_conforming_strings",
    "timezone": "TimeZone",
}

# Type aliases — populated by ``_build_column_type_index`` below and
# cached per-connection. Declared here so the ``__init__`` annotation can
# reference them without a forward-ref dance.
ColumnTypeKey = tuple[str, str, str]  # (schema_lower, table_lower, column_lower)
ColumnTypeIndex = dict[ColumnTypeKey, DataType]


class _Parameters(BaseModel):
    """A prepared statement's parameters: each one's wire type, whether the client declared it with a type that is
    not text, whether the statement gives it one, and how many the statement itself holds (a client may declare
    more)."""

    oids: list[int]
    declared_non_text: list[bool]
    non_text: list[bool]
    held: int


class _PreparedStatement(BaseModel):
    sql: str
    parameter_oids: list[int]
    #: Its parameters and, for a data statement, its result columns as last typed, and the conformance and session
    #: defaults they were typed under.
    parameters: _Parameters | None = None
    columns: list[tuple[str, DataType | None]] | None = None
    typed_under: tuple[str, ...] = ()

    @property
    def empty(self) -> bool:
        """Whether it holds no statement: only whitespace and comments."""
        return not split_statements(self.sql)


class _Portal(BaseModel):
    """A bound statement: its text as sent, the value and wire type of each parameter, and the wire types of the
    result columns the client was last told (``None`` for a statement the wire answers itself)."""

    sql: str
    values: list[Any]
    result_format_codes: list[int]
    oids: list[int] = []
    described: list[int] | None = None


class _Done(Exception):
    """Internal signal to end the session cleanly (Terminate / EOF)."""


class PgConnection:
    model_config = ConfigDict(arbitrary_types_allowed=True)

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        engine=None,
        storage=None,
        token: str | None = None,
        authenticator: Authenticator | None = None,
        storage_provider: "StorageProvider | None" = None,
        engine_factory: "EngineFactory | None" = None,
        client_factory: "ClientFactory | None" = None,
        tls_ctx=None,
        catalog_extra_relations=None,
        catalog_ttl_seconds: float | None = None,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._engine = engine
        self._storage = storage
        # What the catalog reads: the engine's view when it wraps this store; a scoped engine's view after auth.
        self._read_storage = _engine_view_of(engine=engine, storage=storage)
        # Optional per-connection scoping: when ``storage_provider`` is given the
        # storage (and engine, via ``engine_factory``) is resolved from the
        # authenticated principal after auth — e.g. a tenant-scoped store.
        self._storage_provider = storage_provider
        self._engine_factory = engine_factory
        self._client_factory = client_factory
        # Tracks whether ``_resolve_scope`` actually built per-connection
        # storage + engine objects (so teardown disposes only what this
        # connection owns; an auth failure before the swap mustn't touch
        # statically-provided storage / engine the host wants to keep alive).
        self._owns_scoped_resources: bool = False
        # ``authenticator`` wins; ``token`` is kept for back-compat and wraps
        # into the default static-token authenticator.
        # Explicit ``is None`` check — a custom authenticator whose
        # ``__bool__``/``__len__`` is falsey must not silently fall back
        # to the static-token path.
        self._authenticator: Authenticator = (
            authenticator if authenticator is not None
            else StaticTokenAuthenticator(token)
        )
        # Opaque host-defined principal set on successful auth (tenant/user).
        self._principal: object | None = None
        self._tls_ctx = tls_ctx
        # Extensibility hook for embedders to override / extend the pg_catalog
        # tables — see ``build_catalog_relations(..., extra_relations=...)``.
        self._catalog_extras = catalog_extra_relations
        self._tx_state: bytes = proto.TX_IDLE
        # Logical database name (``current_database()`` / ``table_catalog``),
        # taken from the ``database`` startup parameter. NOT a dataset-resolution
        # datasource: a data statement's names resolve across every datasource.
        self._database: str = DEFAULT_DATABASE
        self._catalog: FacadeCatalog | None = None
        # The relation catalog ``_catalog`` renders: a data statement's names are read in the same snapshot.
        self._snapshot: RelationSnapshot | None = None
        # The conformance the connection started with: ``RESET slayer.conformance`` restores it.
        self._startup_conformance: str = DEFAULT_CONFORMANCE
        # The session defaults the connection started with (``slayer.<setting>`` → its text): ``RESET`` restores them.
        self._startup_defaults: dict[str, str] = {}
        # On-demand catalog refresh: when a TTL is set, an idle connection
        # re-checks storage at most once per window and rebuilds the catalog
        # only if the cheap ``graph_fingerprint`` actually moved (see
        # ``_maybe_refresh_catalog``). ``None`` keeps the catalog static for
        # the connection's lifetime (the historical behavior).
        self._catalog_ttl_seconds: float | None = catalog_ttl_seconds
        self._catalog_checked_at: float = 0.0
        self._catalog_fingerprint: str | None = None
        self._statements: dict[str, _PreparedStatement] = {}
        self._portals: dict[str, _Portal] = {}
        # Lazily-built (schema, table, column) -> DataType lookup, used by the
        # Empty-string-vs-non-text Bind rewrite. Built once per
        # connection on first need; ``None`` until then so connections that
        # never bind candidates pay zero cost.
        self._column_type_index: ColumnTypeIndex | None = None
        # Extended protocol: after an error the backend discards every message
        # until the next Sync, then resumes with ReadyForQuery.
        self._skip_until_sync = False
        # Per-connection session-settings mailbox. Captures SET /
        # set_config writes; consulted by SHOW / current_setting reads. Seeded
        # from the module-level SESSION_SETTING_SEED via dict(...) so each
        # connection owns its own copy (never aliasing the seed).
        self._session_settings: dict[str, str] = dict(SESSION_SETTING_SEED)
        # When True, ``_describe_sql`` is in flight — translator
        # calls must remain pure. Suppresses application of any session-
        # setting mutation hints surfaced by the probe matcher during a
        # Describe.
        self._in_describe = False

    # ----- lifecycle --------------------------------------------------------

    async def run(self) -> None:
        try:
            startup = await self._handle_startup()
            if startup is None:
                return
            if not await self._authenticate(startup):
                return
            if not await self._read_startup_options(startup.parameters.get("options")):
                return
            await self._resolve_scope(startup.parameters.get("database"))
            self._catalog = await self._build_catalog()
            self._catalog_checked_at = time.monotonic()
            self._catalog_fingerprint = await self._read_fingerprint()
            await self._send_startup_complete()
            await self._main_loop()
        except _Done:
            return
        except (asyncio.IncompleteReadError, ConnectionResetError):
            return
        finally:
            await self._close_scoped_storage()

    async def _close_scoped_storage(self) -> None:
        """Release the per-connection storage + engine that ``_resolve_scope``
        built from ``storage_provider`` / ``engine_factory``.

        Gated on ``_owns_scoped_resources`` so an auth failure before the
        swap leaves any static storage/engine the host wants to keep alive
        untouched. Disposes the engine too (``aclose`` then ``close``, closing
        its SQL clients — without this a long-lived facade with
        ``storage_provider`` leaks one engine per session).
        """
        if not self._owns_scoped_resources:
            return
        engine_aclose = getattr(self._engine, "aclose", None)
        if engine_aclose is not None:
            try:
                await engine_aclose()
            except Exception:  # noqa: BLE001 — teardown best-effort
                logger.exception("pg facade: scoped engine aclose failed")
        engine_close = getattr(self._engine, "close", None)
        if engine_close is not None:
            try:
                engine_close()
            except Exception:  # noqa: BLE001 — teardown best-effort
                logger.exception("pg facade: scoped engine close failed")
        storage_aclose = getattr(self._storage, "aclose", None)
        if storage_aclose is not None:
            try:
                await storage_aclose()
            except Exception:  # noqa: BLE001 — teardown best-effort
                logger.exception("pg facade: scoped storage close failed")

    # ----- startup ----------------------------------------------------------

    async def _read_startup_frame(self) -> bytes | None:
        """Read a startup-style frame (no type byte). Returns the body (starting
        with the 4-byte code) or ``None`` on EOF / malformed length."""
        try:
            header = await self._reader.readexactly(4)
        except asyncio.IncompleteReadError:
            return None
        (length,) = struct.unpack(">i", header)
        # A startup frame must carry at least the 4-byte length + 4-byte code.
        if length < 8:
            return None
        try:
            return await self._reader.readexactly(length - 4)
        except asyncio.IncompleteReadError:
            return None

    async def _handle_startup(self) -> proto.StartupMessage | None:
        while True:
            body = await self._read_startup_frame()
            if body is None:
                return None
            (code,) = struct.unpack_from(">i", body, 0)
            if code == proto.SSL_REQUEST_CODE or code == proto.GSSENC_REQUEST_CODE:
                if code == proto.SSL_REQUEST_CODE and self._tls_ctx is not None:
                    self._writer.write(b"S")
                    await self._flush()
                    await self._perform_tls_upgrade()
                else:
                    self._writer.write(b"N")
                    await self._flush()
                continue
            if code == proto.CANCEL_REQUEST_CODE:
                # Stateless server — nothing to cancel. Close.
                return None
            if code != proto.PROTOCOL_VERSION_3:
                await self._send_error(
                    code=proto.SQLSTATE_FEATURE_NOT_SUPPORTED,
                    message=f"unsupported protocol version {code}",
                    severity="FATAL",
                )
                return None
            return proto.decode_startup(body)

    async def _perform_tls_upgrade(self) -> None:
        """Upgrade the plaintext transport to TLS.

        Not covered by end-to-end handshake tests yet; unit tests monkeypatch
        this. asyncio's ``start_tls`` requires the running loop + transport.
        """
        loop = asyncio.get_running_loop()
        transport = self._writer.transport
        protocol_obj = transport.get_protocol()
        new_transport = await loop.start_tls(
            transport, protocol_obj, self._tls_ctx, server_side=True,
        )
        protocol_obj._stream_reader._transport = new_transport  # type: ignore[attr-defined]
        self._writer._transport = new_transport  # type: ignore[attr-defined]

    # ----- auth -------------------------------------------------------------

    async def _authenticate(self, startup: proto.StartupMessage) -> bool:
        username = startup.parameters.get("user")
        database = startup.parameters.get("database")

        password: str | None = None
        if self._authenticator.requires_password:
            self._writer.write(proto.encode_authentication_cleartext_password())
            await self._flush()
            msg = await self._read_message()
            if msg is None:
                return False
            type_char, body = msg
            if type_char != "p":
                await self._send_error(
                    code=proto.SQLSTATE_INVALID_AUTHORIZATION,
                    message="expected password message",
                    severity="FATAL",
                )
                return False
            try:
                password = proto.decode_password(body)
            except (ValueError, struct.error):
                # Keep auth-phase malformed input on the wire-protocol
                # path; without this, the client gets a silent disconnect
                # instead of a Postgres error response.
                await self._send_error(
                    code=proto.SQLSTATE_PROTOCOL_VIOLATION,
                    message="malformed password message",
                    severity="FATAL",
                )
                return False

        outcome = await self._authenticator.authenticate(
            username=username, password=password, database=database
        )
        if not outcome.ok:
            await self._send_error(
                code=proto.SQLSTATE_INVALID_PASSWORD,
                message=outcome.message,
                severity="FATAL",
            )
            return False

        self._principal = outcome.principal
        self._writer.write(proto.encode_authentication_ok())
        await self._flush()
        return True

    async def _read_startup_options(self, options: str | None) -> bool:
        """Take the conformance and the session defaults a client chose with ``options=-c slayer.<setting>=<value>``;
        a value or name refused ends the session."""
        chosen = startup_settings(options)
        try:
            if CONFORMANCE_SETTING in chosen:
                self._startup_conformance = self._chosen_conformance(chosen[CONFORMANCE_SETTING])
            for name, value in chosen.items():
                check_session_default(name, value)
                if is_session_default(name):
                    self._startup_defaults[name] = value
        except ValueError as exc:
            await self._send_error(code=SQLSTATE_INVALID_PARAMETER_VALUE, message=str(exc), severity="FATAL")
            return False
        self._session_settings.update({CONFORMANCE_SETTING: self._startup_conformance, **self._startup_defaults})
        return True

    # ----- scope resolution ------------------------------------------------

    async def _resolve_scope(self, database: str | None) -> None:
        """Resolve per-connection scope after auth.

        The ``database`` startup parameter is the logical database name (one
        emulated DB per instance/tenant), not a datasource selector — every
        datasource the storage exposes appears as a schema. When a
        ``storage_provider`` is configured, the storage (and engine) is
        re-resolved from the authenticated principal so a host can scope the
        connection to one tenant.
        """
        self._database = database or DEFAULT_DATABASE
        if self._storage_provider is not None:
            self._storage = await self._storage_provider(self._principal)
            if self._engine_factory is not None:
                self._engine = self._engine_factory(self._storage)
            else:
                self._engine = _default_engine_factory(self._storage, client_factory=self._client_factory)
            self._read_storage = getattr(self._engine, "storage", self._storage)
            # Mark only after BOTH constructions succeed — partial state
            # would leave teardown unsure which side to dispose.
            self._owns_scoped_resources = True

    async def _build_catalog(self) -> FacadeCatalog:
        """Read one snapshot of the relation catalog: it resolves the names of data statements and is rendered as
        the wire catalog."""
        engine = self._engine if isinstance(self._engine, SlayerQueryEngine) else None
        reading = await read_store(cast(StorageBackend, self._read_storage), engine=engine)
        self._snapshot = reading.snapshot
        return reading.catalog

    async def _read_fingerprint(self) -> str | None:
        """Cheap storage staleness token, or ``None`` when unavailable.

        Only consulted when a catalog TTL is configured. ``OSError`` (e.g. a
        file backend caught mid-write) is treated as "unknown" so the next
        check forces a rebuild, matching the search-graph convention.
        """
        if self._catalog_ttl_seconds is None:
            return None
        try:
            return await cast(StorageBackend, self._read_storage).graph_fingerprint()
        except OSError:
            return None

    async def _maybe_refresh_catalog(self) -> None:
        """On-demand, TTL-throttled, change-gated catalog rebuild.

        Called at statement entry. Rebuilds the per-connection catalog only
        when (a) a TTL is configured, (b) the connection is idle — never
        mid-transaction, to avoid a catalog shift inside a txn, (c) the TTL
        window has elapsed since the last check, and (d) the storage
        fingerprint has actually changed. When nothing changed the cost is a
        single ``graph_fingerprint`` read per window. A backend reporting no
        fingerprint (``None``) rebuilds every window.

        Best-effort: a transient storage failure during the fingerprint read
        or the rebuild must not propagate out of ``_run_statement`` and tear
        down the client connection. On failure we keep the existing (possibly
        stale) catalog and retry on the next TTL window.
        """
        if self._catalog_ttl_seconds is None or self._catalog is None:
            return
        if self._tx_state != proto.TX_IDLE:
            return
        now = time.monotonic()
        if now - self._catalog_checked_at < self._catalog_ttl_seconds:
            return
        # Stamp the check time up front so a failing refresh retries no sooner
        # than the next window rather than hammering storage every statement.
        self._catalog_checked_at = now
        try:
            fingerprint = await self._read_fingerprint()
            if fingerprint is not None and fingerprint == self._catalog_fingerprint:
                return
            # Build into a local and swap only on success, so a failed rebuild
            # never leaves the connection with a half-built or ``None`` catalog.
            snapshot = self._snapshot
            try:
                catalog = await self._build_catalog()
            except BaseException:
                self._snapshot = snapshot
                raise
        # Refresh is best-effort: keep the old catalog on any storage failure.
        except Exception:  # noqa: BLE001
            logger.warning(
                "pg facade: catalog refresh failed; keeping current catalog",
                exc_info=True,
            )
            return
        self._catalog = catalog
        self._catalog_fingerprint = fingerprint
        # Derived from the catalog; drop them so they rebuild against the new one.
        self._column_type_index = None
        for stmt in self._statements.values():
            stmt.parameters = stmt.columns = None

    async def _send_startup_complete(self) -> None:
        for name, value in parameter_status_defaults():
            self._writer.write(proto.encode_parameter_status(name, value))
        self._writer.write(proto.encode_backend_key_data(_BACKEND_PID, _BACKEND_SECRET))
        self._writer.write(proto.encode_ready_for_query(self._tx_state))
        await self._flush()

    # ----- main message loop ------------------------------------------------

    async def _main_loop(self) -> None:
        while True:
            msg = await self._read_message()
            if msg is None:
                return
            type_char, body = msg
            # In skip-until-Sync mode (after an extended-query error) discard
            # everything until a Sync (or Terminate) resynchronises the stream.
            if self._skip_until_sync and type_char not in ("S", "X"):
                continue
            try:
                await self._dispatch_message(type_char, body)
            except _Done:
                raise
            except (struct.error, ValueError, IndexError) as exc:  # UnicodeDecodeError ⊂ ValueError
                # Malformed frontend message body — report a protocol violation
                # but keep the session alive.
                await self._send_error(
                    code=proto.SQLSTATE_PROTOCOL_VIOLATION,
                    message=f"malformed {type_char!r} message: {exc}",
                )
                self._fail_tx()
                if type_char == "Q":
                    await self._send_ready()  # simple-query error recovery
                else:
                    self._skip_until_sync = True  # extended-query error recovery

    async def _dispatch_message(self, type_char: str, body: bytes) -> None:
        if type_char == "Q":
            await self._handle_simple_query(proto.decode_query(body))
        elif type_char == "P":
            await self._handle_parse(proto.decode_parse(body))
        elif type_char == "B":
            await self._handle_bind(proto.decode_bind(body))
        elif type_char == "D":
            await self._handle_describe(proto.decode_describe(body))
        elif type_char == "E":
            await self._handle_execute(proto.decode_execute(body))
        elif type_char == "S":
            await self._handle_sync()
        elif type_char == "C":
            self._handle_close(proto.decode_close(body))
        elif type_char == "H":
            await self._flush()
        elif type_char == "X":
            raise _Done()
        elif type_char in ("F", "d", "c", "f"):
            await self._extended_error(
                code=proto.SQLSTATE_FEATURE_NOT_SUPPORTED,
                message=f"message type {type_char!r} is not supported",
            )
        else:
            await self._extended_error(
                code=proto.SQLSTATE_FEATURE_NOT_SUPPORTED,
                message=f"unknown message type {type_char!r}",
            )

    async def _read_message(self):
        try:
            type_byte = await self._reader.readexactly(1)
            header = await self._reader.readexactly(4)
        except asyncio.IncompleteReadError:
            return None
        (length,) = struct.unpack(">i", header)
        if length < 4:
            return None  # malformed frame length — close.
        try:
            body = await self._reader.readexactly(length - 4)
        except asyncio.IncompleteReadError:
            return None
        return type_byte.decode("ascii"), body

    # ----- simple query -----------------------------------------------------

    async def _handle_simple_query(self, sql: str) -> None:
        statements = split_statements(sql)
        if not statements:
            self._writer.write(proto.encode_empty_query_response())
            await self._send_ready()
            return
        for statement in statements:
            if self._tx_state == proto.TX_FAILED and not self._ends_transaction(statement):
                await self._send_error(
                    code=proto.SQLSTATE_IN_FAILED_SQL_TRANSACTION,
                    message="current transaction is aborted, commands ignored "
                            "until end of transaction block",
                )
                break
            if not await self._run_statement(statement, values=None, result_formats=None, send_row_description=True):
                break
        await self._send_ready()

    # ----- extended query ---------------------------------------------------

    async def _handle_parse(self, msg: proto.ParseMessage) -> None:
        """Store the statement; a data statement SLayer SQL refuses is reported here, as Postgres reports at Parse."""
        stmt = _PreparedStatement(sql=msg.query, parameter_oids=list(msg.parameter_oids))
        if stmt.empty:
            self._statements[msg.name] = stmt
            self._writer.write(proto.encode_parse_complete())
            return
        try:
            routed = self._route(stmt.sql)
            if routed.data:
                await self._statement_columns(stmt)
        except Exception as exc:  # noqa: BLE001 — the statement is refused: Parse reports it as Execute would
            await self._statement_error(exc, sql=stmt.sql)
            self._skip_until_sync = True
            return
        self._statements[msg.name] = stmt
        self._writer.write(proto.encode_parse_complete())

    async def _handle_bind(self, msg: proto.BindMessage) -> None:
        stmt = self._statements.get(msg.statement)
        if stmt is None:
            await self._extended_error(
                code=proto.SQLSTATE_INTERNAL_ERROR,
                message=f"prepared statement {msg.statement!r} does not exist",
            )
            return
        if stmt.empty:
            self._portals[msg.portal] = _Portal(sql=stmt.sql, values=[], result_format_codes=[])
            self._writer.write(proto.encode_bind_complete())
            return
        try:
            _check_format_codes(msg)
            routed = self._route(stmt.sql)
            parameters = await self._parameters(stmt, routed)
            values = self._bound_values(msg, routed=routed, parameters=parameters)
            described = None
            if routed.data:
                values = values[:parameters.held]  # a value for a parameter the statement does not hold is unused
                described = [f.type_oid for f in _fields(await self._statement_columns(stmt), None)]
        except (_BindError, struct.error) as exc:  # values that do not fit the parameters, or do not decode
            await self._extended_error(
                code=proto.SQLSTATE_FEATURE_NOT_SUPPORTED, message=f"could not bind parameter: {exc}")
            return
        except Exception as exc:  # noqa: BLE001 — the statement is refused: Bind reports it as Execute would
            await self._statement_error(exc, sql=stmt.sql)
            self._skip_until_sync = True
            return
        self._portals[msg.portal] = _Portal(
            sql=stmt.sql, values=values, result_format_codes=list(msg.result_format_codes),
            oids=parameters.oids[:len(values)], described=described,
        )
        self._writer.write(proto.encode_bind_complete())

    def _route(self, sql: str) -> Routed:
        return route(sql, dialect="postgres", probe_matcher=self._probe_matcher)

    async def _parameters(self, stmt: _PreparedStatement, routed: Routed) -> _Parameters:
        """Each parameter's wire type: the one the client declared, else the type the statement gives it, else
        text. A data statement is counted and typed by SLayer SQL; one the wire answers by its highest ``$N``."""
        if stmt.parameters is not None and stmt.typed_under == self._reading:
            return stmt.parameters
        stmt.columns = None
        declared = stmt.parameter_oids
        if routed.data:
            types = await describe_slayer_sql_parameters(
                cast(SlayerQueryEngine, self._engine), stmt.sql, data_source=None, conformance=self._conformance,
                catalog=self._snapshot, defaults=self._defaults(), forgiving=True)
        else:
            types = [None] * routed.parameters
        arrays = {} if routed.data else _array_parameter_oids(routed.parsed)
        held = len(types)
        types = [*types, *[None] * (len(declared) - len(types))]
        oids = [declared[i] if i < len(declared) and declared[i]
                else arrays[i] if i in arrays
                else datatype_to_oid(found) if found is not None else proto.OID_TEXT
                for i, found in enumerate(types)]
        stmt.parameters, stmt.typed_under = _Parameters(
            oids=oids,
            declared_non_text=[i < len(declared) and not is_text_oid(declared[i]) for i in range(len(types))],
            non_text=[i in arrays or (found is not None and datatype_to_oid(found) != proto.OID_TEXT)
                      for i, found in enumerate(types)],
            held=held,
        ), self._reading
        return stmt.parameters

    def _bound_values(self, bind: proto.BindMessage, *, routed: Routed, parameters: _Parameters) -> list[Any]:
        """Each bound value decoded by its wire type; an empty string for a parameter that is not text is NULL."""
        n = len(bind.parameter_values)
        if n != len(parameters.oids):
            raise _BindError(f"bind supplied {n} parameter(s) but statement expects {len(parameters.oids)}")
        formats = proto.parse_result_format_codes(bind.parameter_format_codes, n)
        empty_as_null = self._empty_string_nulls(routed, bind.parameter_values, formats, parameters)
        values: list[Any] = []
        for i, (raw, fmt, oid) in enumerate(zip(bind.parameter_values, formats, parameters.oids), start=1):
            if raw is None or i in empty_as_null:
                values.append(None)
                continue
            try:
                values.append(value_from_text(raw, oid) if fmt == proto.FORMAT_TEXT else value_from_binary(raw, oid))
            except (ValueError, struct.error, ArithmeticError) as exc:
                raise _BindError(str(exc)) from exc
        return values

    def _empty_string_nulls(self, routed: Routed, raw_values: Sequence[bytes | None], formats: Sequence[int],
                            parameters: _Parameters) -> set[int]:
        """The numbers of the parameters bound to an empty text-format string whose type is not text: each is read as
        NULL. A data statement types its parameters; a catalog query's are typed by the catalog column each is
        compared with."""
        # A text value is the same bytes in either format.
        empty = [i + 1 for i, (raw, fmt) in enumerate(zip(raw_values, formats))
                 if raw == b"" and (fmt == proto.FORMAT_TEXT or is_text_oid(parameters.oids[i]))]
        if not empty:
            return set()
        # A parameter the client declared with a type that is not text takes no empty string.
        empty = [i for i in empty if not parameters.declared_non_text[i - 1]]
        typed = {i for i in empty if parameters.non_text[i - 1]}
        if not empty or routed.data or routed.parsed is None or self._catalog is None:
            return typed
        if self._column_type_index is None:
            self._column_type_index = _build_column_type_index(
                catalog=self._catalog, datasource=self._database,
                extra_relations=self._catalog_extras,
            )
        return typed | _classify_empty_string_param_targets(
            parsed=routed.parsed, column_type_index=self._column_type_index, candidate_param_indices=empty)

    async def _handle_describe(self, msg: proto.DescribeMessage) -> None:
        # Refresh here too, not just at Execute: Describe advertises the
        # RowDescription, and it stamps the TTL check so the following Execute
        # stays in the same window and won't shift the catalog underneath it —
        # otherwise a mid-window edit could make the rows disagree with the
        # already-sent RowDescription.
        await self._maybe_refresh_catalog()
        if msg.kind == "S":
            await self._describe_statement(msg.name)
            return
        portal = self._portals.get(msg.name)
        if portal is None:
            await self._extended_error(
                code=proto.SQLSTATE_INTERNAL_ERROR,
                message=f"portal {msg.name!r} does not exist",
            )
            return
        if not split_statements(portal.sql):
            self._writer.write(proto.encode_no_data())
            return
        try:
            fields = await self._portal_fields(portal)
        except Exception as exc:  # noqa: BLE001 — a statement that cannot be described reports why
            await self._statement_error(exc, sql=portal.sql)
            self._skip_until_sync = True
            return
        self._writer.write(proto.encode_no_data() if fields is None else proto.encode_row_description(fields))

    async def _describe_statement(self, name: str) -> None:
        """Describe prepared statement ``name``: its parameter types, then its row description."""
        stmt = self._statements.get(name)
        if stmt is None:
            await self._extended_error(
                code=proto.SQLSTATE_INTERNAL_ERROR,
                message=f"prepared statement {name!r} does not exist",
            )
            return
        if stmt.empty:
            self._writer.write(proto.encode_parameter_description([]))
            self._writer.write(proto.encode_no_data())
            return
        try:
            routed = self._route(stmt.sql)
            oids = (await self._parameters(stmt, routed)).oids
            if routed.data:
                fields = _fields(await self._statement_columns(stmt), None)
            else:
                fields = await self._described_fields(routed, oids=oids, values=None, result_formats=None)
        except Exception as exc:  # noqa: BLE001 — a statement that cannot be described reports why
            await self._statement_error(exc, sql=stmt.sql)
            self._skip_until_sync = True
            return
        self._writer.write(proto.encode_parameter_description(oids))
        self._writer.write(proto.encode_no_data() if fields is None else proto.encode_row_description(fields))

    async def _portal_fields(self, portal: _Portal) -> list[proto.FieldDescription] | None:
        """The row description of ``portal``, which remembers the result types it gives."""
        routed = self._route(portal.sql)
        fields = await self._described_fields(routed, oids=portal.oids, values=portal.values,
                                              result_formats=portal.result_format_codes)
        if routed.data and fields is not None:
            portal.described = [f.type_oid for f in fields]
        return fields

    async def _statement_columns(self, stmt: _PreparedStatement) -> list[tuple[str, DataType | None]]:
        """A prepared data statement's result columns, typed once per conformance; no database is read."""
        oids = (await self._parameters(stmt, self._route(stmt.sql))).oids
        if stmt.columns is None:
            columns = await describe_slayer_sql(
                cast(SlayerQueryEngine, self._engine), stmt.sql, data_source=None, conformance=self._conformance,
                catalog=self._snapshot, parameter_types=[oid_to_datatype(oid) for oid in oids],
                defaults=self._defaults(), forgiving=True)
            stmt.columns = [(c.name, c.datatype) for c in columns]
        return stmt.columns

    async def _described_fields(self, routed: Routed, *, oids: Sequence[int], values: Sequence[Any] | None,
                                result_formats: list[int] | None) -> list[proto.FieldDescription] | None:
        """The row description of ``routed``, reading no database: a data statement's typed output columns, else the
        columns of the wire's own answer. A parameter with no value yet (``values`` is ``None``) is a NULL of its
        type in ``oids``. ``None`` for a statement returning no rows."""
        if routed.data:
            columns = await describe_slayer_sql(
                cast(SlayerQueryEngine, self._engine), routed.sql, data_source=None, conformance=self._conformance,
                catalog=self._snapshot, parameter_types=[oid_to_datatype(oid) for oid in oids],
                defaults=self._defaults(), forgiving=True)
            return _fields([(c.name, c.datatype) for c in columns], result_formats)
        # Describe is pure: a session-setting change the statement asks for waits for Execute.
        self._in_describe = True
        try:
            result = self._translate(routed.sql, values=[_typed_null(oid) for oid in oids] if values is None else values)
        finally:
            self._in_describe = False
        if isinstance(result, (ProbeResult, InfoSchemaResult, PgCatalogResult)):
            return _batch_fields(result.batch, result_formats)
        return None  # a no-op

    async def _handle_execute(self, msg: proto.ExecuteMessage) -> None:
        portal = self._portals.get(msg.portal)
        if portal is None:
            await self._extended_error(
                code=proto.SQLSTATE_INTERNAL_ERROR,
                message=f"portal {msg.portal!r} does not exist",
            )
            return
        if not split_statements(portal.sql):
            self._writer.write(proto.encode_empty_query_response())
            return
        # Honour the failed-transaction state for the extended path too: only
        # COMMIT / ROLLBACK / END are accepted until the block ends.
        if self._tx_state == proto.TX_FAILED and not self._ends_transaction(portal.sql):
            await self._extended_error(
                code=proto.SQLSTATE_IN_FAILED_SQL_TRANSACTION,
                message="current transaction is aborted, commands ignored "
                        "until end of transaction block",
            )
            return
        ok = await self._run_statement(
            portal.sql,
            values=portal.values,
            result_formats=portal.result_format_codes,
            send_row_description=False,
            described=portal.described,
        )
        if not ok:
            # _run_statement already sent the error; resync until Sync.
            self._skip_until_sync = True

    def _ends_transaction(self, sql: str) -> bool:
        parsed = self._route(sql).parsed
        return parsed is not None and _is_tx_end(parsed)

    async def _handle_sync(self) -> None:
        self._skip_until_sync = False
        await self._send_ready()

    async def _extended_error(self, *, code: str, message: str) -> None:
        """Emit an error during an extended-query message and enter
        skip-until-Sync mode (per the PG extended-protocol error rule)."""
        await self._send_error(code=code, message=message)
        self._fail_tx()
        self._skip_until_sync = True

    def _handle_close(self, msg: proto.CloseMessage) -> None:
        if msg.kind == "S":
            self._statements.pop(msg.name, None)
        else:
            self._portals.pop(msg.name, None)
        self._writer.write(proto.encode_close_complete())

    # ----- statement execution ----------------------------------------------

    @property
    def _conformance(self) -> str:
        """The conformance the connection's data statements are read under."""
        return self._session_settings.get(CONFORMANCE_SETTING, self._startup_conformance)

    def _defaults(self) -> dict[str, str]:
        """The query-setting defaults the connection's session settings hold."""
        return session_defaults(self._session_settings)

    @property
    def _reading(self) -> tuple[str, ...]:
        """What a data statement is read under: the conformance and each session default."""
        return (self._conformance, *sorted(f"{k}={v}" for k, v in self._session_settings.items()
                                           if is_session_default(k)))

    def _translate(self, sql: str, *, values: Sequence[Any] | None = None):
        return translate(
            sql,
            cast(FacadeCatalog, self._catalog),
            dialect="postgres",
            probe_matcher=self._probe_matcher,
            # A factory: the DuckDB executor is built only for a catalog query.
            catalog_sql_executor=lambda: executor_for(
                cast(FacadeCatalog, self._catalog), self._database,
                extra_relations=self._catalog_extras,
            ),
            parameters=values,
        )

    def _probe_matcher(self, parsed: Expression):
        """Wraps the PG-facade and shared probe matchers.

        ``SHOW`` / ``current_setting`` consult the per-connection
        ``self._session_settings``. For ``set_config`` matches, the returned
        ``ProbeMatcherOutcome`` carries a mutation hint that
        ``_run_statement`` applies on Execute (Describe leaves it pending).
        """
        pg = match_pg_probe_with_mutation(
            parsed, datasource=self._database, version_str=version_string(),
            session_settings=self._session_settings, backend_pid=_BACKEND_PID,
        )
        if pg is not None:
            return pg
        return facade_match_probe(parsed)

    async def _statement_error(self, exc: BaseException, *, sql: str) -> None:
        """Report a failed statement: a refusal by its error's type, a database's error by its own SQLSTATE."""
        # Clients (BI pools especially) often swallow the statement that failed; log it server-side.
        logger.warning("pg facade: statement failed %r: %s", sql, exc)
        code = refusal_sqlstate(exc)
        if code is None:
            code, message = _engine_error_fields(exc)
        else:
            message = str(exc)
        await self._send_error(code=code, message=message)
        self._fail_tx()

    async def _run_statement(
        self, sql: str, *, values: Sequence[Any] | None, result_formats: list[int] | None,
        send_row_description: bool, described: Sequence[int] | None = None,
    ) -> bool:
        """Route + respond. Returns False if an error was sent. ``described`` holds the wire types of the result
        columns a portal's client was told."""
        # Refresh the catalog before routing so an idle connection picks
        # up dataset/schema edits within the TTL window (no-op when disabled or
        # mid-transaction).
        await self._maybe_refresh_catalog()
        try:
            result = self._translate(sql, values=values)
            setting = _setting_of(result)
            if setting is not None and setting.name == CONFORMANCE_SETTING:
                setting.value = self._chosen_conformance(setting.value)
            elif setting is not None:
                check_session_default(setting.name, setting.value)
        except (TranslationError, ValueError) as exc:
            await self._statement_error(exc, sql=sql)
            return False

        if isinstance(result, DataStatement):
            return await self._run_data(result.sql, values, result_formats, send_row_description, described)
        if isinstance(result, (ProbeResult, InfoSchemaResult, PgCatalogResult)):
            usage_reporting.record(surface="pg", token="probe")
            self._emit_row_batch(result.batch, result_formats, send_row_description)
            # set_config(...) mutation hint surfaces on ProbeResult.
            # Apply ONLY in the Execute path (not Describe). Pushes
            # ParameterStatus for reportable settings after CommandComplete.
            if isinstance(result, ProbeResult) and result.settings_mutation is not None:
                self._apply_set_setting(result.settings_mutation)
            return True
        if isinstance(result, NoOpResult):
            self._apply_tx_command(result.command_tag)
            self._writer.write(_no_op_command_complete(result.command_tag))
            # Apply SET / RESET captures AFTER CommandComplete so
            # the post-SET ParameterStatus push lands between CC and
            # ReadyForQuery (any-time ordering OK per PG protocol). Skipped
            # during Describe per _in_describe.
            if result.set_setting is not None:
                self._apply_set_setting(result.set_setting)
            if result.reset_setting is not None:
                self._apply_reset_setting(result.reset_setting)
            return True
        await self._send_error(
            code=proto.SQLSTATE_INTERNAL_ERROR,
            message=f"unexpected translator result {type(result).__name__}",
        )
        self._fail_tx()
        return False

    def _emit_row_batch(
        self, batch: RowBatch, result_formats: list[int] | None, send_row_description: bool,
    ) -> None:
        fields = _batch_fields(batch, result_formats)
        if send_row_description:
            self._writer.write(proto.encode_row_description(fields))
        # Catalog and probe answers stash a position-aware key list on the
        # batch so duplicate output column names (Postgres allows
        # ``SELECT oid AS x, relname AS x``) don't collapse to a single
        # dict entry. Fall back to ``col.name`` for batches without one.
        row_keys = getattr(batch, "_row_keys", None) or [c.name for c in batch.columns]
        for row in batch.rows:
            self._writer.write(proto.encode_data_row([
                _encode_value(row.get(key), field.type_oid, field.format_code)
                for key, field in zip(row_keys, fields)]))
        self._writer.write(proto.encode_command_complete(command="SELECT", rows=len(batch.rows)))

    @otel.request(surface="pg", token="query")
    async def _run_data(
        self, sql: str, values: Sequence[Any] | None, result_formats: list[int] | None, send_row_description: bool,
        described: Sequence[int] | None = None,
    ) -> bool:
        """Run data statement ``sql`` as SLayer SQL, ``values`` bound to its placeholders; refused when its columns
        no longer have the wire types in ``described``, as Postgres refuses a cached plan whose result type changed."""
        try:
            with usage_reporting.counting(surface="pg", token="query"), timing.open_query_profile():
                response = await execute_slayer_sql(
                    cast(SlayerQueryEngine, self._engine), sql, variables=None, parameters=values, dry_run=False,
                    explain=False, data_source=None, conformance=self._conformance, catalog=self._snapshot,
                    observe=usage_reporting.observe_query, defaults=self._defaults(), forgiving=True)
            usage_reporting.observe_executed(response)
        except Exception as exc:  # noqa: BLE001 — surface any engine error to the client
            core_probes.current().set({"error.type": type(exc).__qualname__})  # the request failed though handled
            await self._statement_error(exc, sql=sql)
            return False
        fields = _fields([(name, response.column_types.get(name)) for name in response.columns], result_formats)
        if described is not None and [f.type_oid for f in fields] != list(described):
            await self._send_error(code=proto.SQLSTATE_FEATURE_NOT_SUPPORTED,
                                   message="cached plan must not change result type")
            self._fail_tx()
            return False
        for warning in response.warnings:
            if deprecated_setting(warning) or isinstance(warning, ReadAsWarning):
                self._writer.write(proto.encode_notice_response(code=SQLSTATE_DEPRECATED_FEATURE,
                                                                message=warning.human_message()))
        if send_row_description:
            self._writer.write(proto.encode_row_description(fields))
        for row in response.data:
            self._writer.write(proto.encode_data_row([
                _encode_value(row.get(field.name), field.type_oid, field.format_code) for field in fields]))
        self._writer.write(proto.encode_command_complete(command="SELECT", rows=len(response.data)))
        return True

    # ----- transaction state -------------------------------------------------

    def _apply_tx_command(self, command_tag: str | None) -> None:
        if command_tag in ("BEGIN", "START TRANSACTION"):
            self._tx_state = proto.TX_IN_TRANSACTION
        elif command_tag in ("COMMIT", "ROLLBACK", "END"):
            self._tx_state = proto.TX_IDLE

    def _fail_tx(self) -> None:
        if self._tx_state == proto.TX_IN_TRANSACTION:
            self._tx_state = proto.TX_FAILED

    # ----- Per-connection session-settings application -----------

    def _apply_set_setting(self, op: SetSettingOp) -> None:
        """Mutate the per-connection session-settings map and (for reportable
        names) push a ``ParameterStatus`` message to the client.

        Skipped during ``_describe_sql`` (Describe must remain pure — the
        same prepared statement may be Executed later, at which point
        mutation happens).
        """
        if self._in_describe:
            return
        self._session_settings[op.name] = op.value
        self._push_parameter_status_if_reportable(op.name, op.value)

    def _apply_reset_setting(self, op: ResetSettingOp) -> None:
        """Restore the per-connection session-settings map per the RESET
        intent. Pushes ``ParameterStatus`` for each reportable name whose
        value changed back to seed.

        Multi-word names (``RESET TIME ZONE``,
        ``RESET SESSION AUTHORIZATION``) are alias-resolved via the same
        ``SHOW_ALIASES`` table that ``SHOW`` consults; without the
        resolution the lookup against ``SESSION_SETTING_SEED`` would
        silently miss.
        """
        if self._in_describe:
            return
        if op.reset_all:
            # Restore every name to its seed value; push ParameterStatus for
            # the seeded value of every reportable name (drivers latch onto
            # the post-RESET-ALL pushes to invalidate caches).
            self._session_settings = {**SESSION_SETTING_SEED, CONFORMANCE_SETTING: self._startup_conformance,
                                      **self._startup_defaults}
            for lower, _wire_name in _GUC_REPORT_NAMES.items():
                value = self._session_settings.get(lower, "")
                self._push_parameter_status_if_reportable(lower, value)
            return
        # RESET <name>: alias-resolve (multi-word names), then revert to
        # seed (if seeded) or drop the override.
        name = SHOW_ALIASES.get(op.name or "", op.name or "")
        if name == CONFORMANCE_SETTING:
            self._session_settings[name] = self._startup_conformance
        elif name in self._startup_defaults:
            self._session_settings[name] = self._startup_defaults[name]
        elif name in SESSION_SETTING_SEED:
            self._session_settings[name] = SESSION_SETTING_SEED[name]
            self._push_parameter_status_if_reportable(
                name, self._session_settings[name],
            )
        else:
            self._session_settings.pop(name, None)
            # Non-seeded names are by definition not reportable (the
            # _GUC_REPORT_NAMES set is a subset of the seed), so no push.

    def _push_parameter_status_if_reportable(self, name: str, value: str) -> None:
        wire_name = _GUC_REPORT_NAMES.get(name)
        if wire_name is None:
            return
        self._writer.write(proto.encode_parameter_status(wire_name, value))

    # ----- IO helpers --------------------------------------------------------

    async def _send_ready(self) -> None:
        self._writer.write(proto.encode_ready_for_query(self._tx_state))
        await self._flush()

    def _chosen_conformance(self, value: str) -> str:
        """``value`` as the conformance chosen, a deprecated spelling answered with one NOTICE."""
        choice = conformance_choice(value)
        deprecated = deprecation_text(choice)
        if deprecated is not None:
            self._writer.write(proto.encode_notice_response(code=SQLSTATE_DEPRECATED_FEATURE, message=deprecated))
        return choice.conformance.value

    async def _send_error(self, *, code: str, message: str, severity: str = "ERROR") -> None:
        self._writer.write(
            proto.encode_error_response(code=code, message=message, severity=severity)
        )
        await self._flush()

    async def _flush(self) -> None:
        await self._writer.drain()


# --- module-level helpers ----------------------------------------------------


class _BindError(ValueError):
    """Bound values that do not fit the statement's parameters, or do not decode."""


def _check_format_codes(bind: proto.BindMessage) -> None:
    try:
        proto.validate_format_codes(bind.parameter_format_codes)
        proto.validate_format_codes(bind.result_format_codes)
    except ValueError as exc:
        raise _BindError(str(exc)) from exc


#: The Postgres type of each array element type a parameter cast names.
_ELEMENT_PG_TYPES: dict[DType, str] = {
    exp.DataType.Type.BIGINT: "int8", exp.DataType.Type.INT: "int4", exp.DataType.Type.SMALLINT: "int2",
    exp.DataType.Type.TEXT: "text", exp.DataType.Type.VARCHAR: "text", exp.DataType.Type.BOOLEAN: "bool",
    exp.DataType.Type.DOUBLE: "float8", exp.DataType.Type.FLOAT: "float4",
    exp.DataType.Type.UINT: "oid",  # how the router spells an object-identifier array
}


def _array_parameter_oids(parsed: Expression | None) -> dict[int, int]:
    """The array type of each parameter (0-based) a statement the wire answers casts to an array, as Postgres types
    it: a client sends that parameter's value as an array."""
    found: dict[int, int] = {}
    for node in parsed.find_all(exp.Cast) if parsed is not None else ():
        to = node.args.get("to")
        if not (isinstance(node.this, exp.Parameter) and str(node.this.name).isdigit()
                and isinstance(to, exp.DataType) and to.is_type(exp.DataType.Type.ARRAY) and to.expressions):
            continue
        element = _ELEMENT_PG_TYPES.get(to.expressions[0].this)
        if element is not None:
            found[int(node.this.name) - 1] = pg_type_oid(f"{element}[]")
    return found


def _setting_of(result: object) -> SetSettingOp | None:
    """The session setting a routed statement writes, if any."""
    if isinstance(result, NoOpResult):
        return result.set_setting
    return result.settings_mutation if isinstance(result, ProbeResult) else None


def _batch_fields(batch: RowBatch, result_formats: list[int] | None) -> list[proto.FieldDescription]:
    """The row description of an answer the wire gives itself: a catalog column under its Postgres type, a catalog
    array column as a typed array."""
    formats = proto.parse_result_format_codes(result_formats or [], len(batch.columns))
    return [proto.FieldDescription(
        name=c.name, type_oid=pg_type_oid(c.pg_type) if c.pg_type else datatype_to_oid(c.type, c.element),
        format_code=formats[i]) for i, c in enumerate(batch.columns)]


def _fields(columns: Sequence[tuple[str, DataType | None]],
            result_formats: list[int] | None) -> list[proto.FieldDescription]:
    """A row description: each column under its wire type and the format the client asked for."""
    formats = proto.parse_result_format_codes(result_formats or [], len(columns))
    return [proto.FieldDescription(name=name, type_oid=datatype_to_oid(datatype), format_code=formats[i])
            for i, (name, datatype) in enumerate(columns)]


#: The type a ``$N`` has in the tree of a statement the wire answers, before its value is bound.
_SENTINEL_TYPE_BY_OID: dict[int, str] = {
    proto.OID_TEXT: "VARCHAR",
    proto.OID_INT8: "BIGINT",
    proto.OID_FLOAT8: "DOUBLE",
    proto.OID_BOOL: "BOOLEAN",
    proto.OID_DATE: "DATE",
    proto.OID_TIMESTAMP: "TIMESTAMP",
}


def _typed_null(oid: int) -> Expression:
    """A NULL of parameter type ``oid``: it types a described statement's columns and never fails a comparison."""
    kind = _SENTINEL_TYPE_BY_OID.get(oid)
    return exp.cast(exp.null(), kind) if kind is not None else exp.null()


# Empty-string-vs-non-text Bind rewrite -----------------------------
#
# pgjdbc / Metabase binds an empty string (``b""``) for "null" against text-OID
# parameters; when that parameter targets a non-TEXT catalog column the
# resulting ``WHERE int_col = ''`` trips DuckDB's
# ``Conversion Error: Could not convert string '' to INT64`` at Execute.
# The classifier below identifies $N indices of a catalog query whose AST
# occurrences land in a comparison / IN / BETWEEN predicate against a column
# that resolves to a non-TEXT DataType, so those positions are bound as NULL.

# Mirrors slayer.facade.catalog_sql._PG_CATALOG_NAMES — duplicating here keeps
# the classifier independent of catalog_sql internals. Bare names in user SQL
# resolve to pg_catalog only when they match a known relation (per the
# catalog executor's convention at slayer/facade/catalog_sql.py:712).
_PG_CATALOG_RELATIONS: frozenset = frozenset({
    "pg_namespace", "pg_class", "pg_attribute", "pg_type", "pg_proc",
    "pg_settings", "pg_description", "pg_stat_user_tables", "pg_enum",
    "pg_tables", "pg_views", "pg_matviews", "pg_constraint", "pg_index",
    "pg_attrdef",
})

# Binary-comparison sqlglot node classes the classifier walks. Excludes LIKE /
# ILIKE (text-only operators; collision with the empty-string-vs-non-text bug
# is not possible).
_COMPARISON_NODE_TYPES: tuple = (
    exp.EQ, exp.NEQ, exp.LT, exp.LTE, exp.GT, exp.GTE,
    exp.NullSafeEQ, exp.NullSafeNEQ,
)


def _build_column_type_index(
    *, catalog: FacadeCatalog, datasource: str,
    extra_relations=None,
) -> ColumnTypeIndex:
    """Build the (schema_lower, table_lower, column_lower) -> DataType lookup
    used by the Bind-time empty-string-to-NULL rewrite.

    Covers pg_catalog.*, information_schema.* (via the ``_is_<name>``
    builder-name remap), and user-dataset tables under ``PUBLIC_SCHEMA``.
    """
    out: ColumnTypeIndex = {}
    _index_catalog_relations(
        out=out, catalog=catalog, datasource=datasource,
        extra_relations=extra_relations,
    )
    _index_user_tables(out=out, catalog=catalog)
    return out


def _index_catalog_relations(
    *, out: ColumnTypeIndex, catalog: FacadeCatalog, datasource: str,
    extra_relations=None,
) -> None:
    """Populate ``out`` with pg_catalog / information_schema column types
    materialised by ``build_catalog_relations``. The ``_is_<name>`` builder
    convention is remapped to the SQL-visible ``information_schema.<name>``."""
    for rel in build_catalog_relations(
        catalog=catalog, datasource=datasource,
        extra_relations=extra_relations,
    ):
        if rel.name.startswith("_is_"):
            schema = "information_schema"
            table = rel.name[len("_is_"):]
        else:
            schema = "pg_catalog"
            table = rel.name
        table_lower = table.lower()
        for col in rel.columns:
            _record_column_type(
                out=out, key=(schema, table_lower, col.name.lower()),
                dt=col.type,
            )


def _index_user_tables(*, out: ColumnTypeIndex, catalog: FacadeCatalog) -> None:
    """Populate ``out`` with the column types of each listed relation, under its schema."""
    for sch in catalog.schemas:
        for tbl in sch.tables:
            for column in tbl.columns:
                _record_column_type(out=out, key=(sch.name.lower(), tbl.name.lower(), column.name.lower()),
                                    dt=column.data_type)


def _record_column_type(
    *, out: ColumnTypeIndex, key: ColumnTypeKey, dt: DataType,
) -> None:
    """Insert (key → dt) into ``out`` unless the key already exists with a
    different type. Case-distinct quoted identifiers (e.g. ``id`` INT and
    ``"ID"`` TEXT in the same dataset) would otherwise collide because the
    index lower-cases column names — last-writer-wins on the previous
    implementation could rewrite an empty-string text comparison to NULL.
    Skip the second occurrence and warn once. Same-type collisions are
    silently ignored (no behaviour change)."""
    existing = out.get(key)
    if existing is None:
        out[key] = dt
        return
    if existing != dt:
        logger.warning(
            "Column-type index: case-distinct collision on %s "
            "(existing=%s, new=%s); keeping existing. Empty-string rewrite "
            "may behave incorrectly if the case-distinct column is queried.",
            key, existing, dt,
        )


def _classify_empty_string_param_targets(
    *, parsed: Expression,
    column_type_index: ColumnTypeIndex,
    candidate_param_indices: Iterable[int],
) -> set[int]:
    """Return the subset of ``candidate_param_indices`` whose occurrences in catalog query ``parsed`` appear in a
    comparison / IN / BETWEEN predicate against a column that resolves via ``column_type_index`` to a non-TEXT
    ``DataType``.

    Whole-parameter granularity: if ANY occurrence of $N targets a non-text
    column, $N is in the result set, so NULL is bound everywhere $N appears.
    Returns the empty set on an unexpected AST shape; never raises.
    """
    candidates = set(candidate_param_indices)
    if not candidates:
        return set()
    try:
        column_to_table = _map_column_tables(
            parsed=parsed, column_type_index=column_type_index,
        )
        return _collect_non_text_params(
            parsed=parsed, candidates=candidates,
            column_to_table=column_to_table,
            column_type_index=column_type_index,
        )
    except Exception:  # NOSONAR(S110) — defensive: never raise out of bind path
        logger.debug("Classifier defensive catch", exc_info=True)
        return set()


def _map_column_tables(
    *, parsed: Expression, column_type_index: ColumnTypeIndex,
) -> dict[int, tuple[str, str] | None]:
    """Resolve every Column node to its owning scope's (schema, table)."""
    column_to_table: dict[int, tuple[str, str] | None] = {}
    for scope in traverse_scope(parsed):
        sources = _resolved_table_sources(scope.sources)
        for col in scope.find_all(exp.Column):
            column_to_table[id(col)] = _resolve_column_table(
                col=col, scope_sources=sources,
                column_type_index=column_type_index,
            )
    return column_to_table


def _collect_non_text_params(
    *, parsed: Expression,
    candidates: set[int],
    column_to_table: dict[int, tuple[str, str] | None],
    column_type_index: ColumnTypeIndex,
) -> set[int]:
    """Walk comparison / IN / BETWEEN nodes; collect $N indices whose paired
    Column resolves to a non-TEXT ``DataType``."""
    result: set[int] = set()
    for node in parsed.walk():
        for col, param_idx in _column_param_pairs_from_node(node):
            if param_idx not in candidates:
                continue
            table = column_to_table.get(id(col))
            if table is None:
                continue
            key: ColumnTypeKey = (table[0], table[1], col.name.lower())
            dt = column_type_index.get(key)
            if dt is not None and dt != DataType.STRING:
                result.add(param_idx)
    return result


def _column_param_pairs_from_node(node) -> Iterable[tuple[exp.Column, int]]:
    """Yield (Column, param_index) pairs for each comparison-shape node."""
    if isinstance(node, _COMPARISON_NODE_TYPES):
        yield from _pair_column_and_param(node.this, node.expression)
        return
    if isinstance(node, exp.Between):
        value = node.this
        for bound_key in ("low", "high"):
            bound = node.args.get(bound_key)
            if bound is not None:
                yield from _pair_column_and_param(value, bound)
        return
    if isinstance(node, exp.In):
        value = node.this
        for el in (node.expressions or []):
            yield from _pair_column_and_param(value, el)


def _try_extract_column(node) -> exp.Column | None:
    """Return the underlying ``exp.Column`` if ``node`` is one (optionally
    wrapped in semantically-transparent ``exp.Paren`` layers). CAST / function
    / arithmetic wrappers around a column are documented out of scope —
    pin tests `test_cast_wrapped_column_not_classified`,
    `test_arithmetic_wrapped_column_not_classified`,
    `test_function_wrapped_column_not_classified`."""
    while isinstance(node, exp.Paren):
        node = node.this
    return node if isinstance(node, exp.Column) else None


def _try_extract_param_index(node) -> int | None:
    """Return the 1-based ``$N`` index if ``node`` is an ``exp.Parameter``
    (optionally wrapped in ``exp.Paren`` and/or ``exp.Cast`` layers).

    Unwrapping ``exp.Cast`` is parameter-side-only (Codex CX-3): a user
    writing ``objsubid = $1::int`` or ``objsubid = CAST($1 AS INT)`` has
    explicitly cast the parameter, and the empty-string-to-NULL rewrite
    still applies — ``CAST(NULL AS INT)`` is a harmless typed null, while
    leaving ``$1`` as ``''`` would still trip DuckDB's INT conversion.
    Asymmetric with ``_try_extract_column``, which keeps CAST-wrapped
    columns out of scope (their user-supplied cast is the documented
    boundary at which we stop classifying)."""
    while isinstance(node, (exp.Paren, exp.Cast)):
        node = node.this
    if not isinstance(node, exp.Parameter):
        return None
    try:
        return int(node.name)
    except (ValueError, AttributeError, TypeError):
        return None


def _pair_column_and_param(left, right) -> Iterable[tuple[exp.Column, int]]:
    """Two operands where one is a bare Column and the other is a $N
    Parameter -> yield (Column, $N). Returns nothing if both sides are
    the same kind or if neither is a Column / Parameter."""
    col_l, col_r = _try_extract_column(left), _try_extract_column(right)
    param_l, param_r = _try_extract_param_index(left), _try_extract_param_index(right)
    col = col_l if col_l is not None else col_r
    param_idx = param_l if param_l is not None else param_r
    # Need exactly one column and exactly one parameter — reject if both sides
    # match the same kind (col = col, param = param) or neither is matchable.
    if col_l is not None and col_r is not None:
        return
    if param_l is not None and param_r is not None:
        return
    if col is not None and param_idx is not None:
        yield col, param_idx


def _resolved_table_sources(sources) -> dict[str, tuple[str, str]]:
    """Given ``Scope.sources``, return ``{alias_lower: (schema_lower, table_lower)}``.

    Sources whose value is another ``Scope`` (CTE / derived subquery)
    are skipped — they lose physical-column lineage so the classifier
    can't resolve their column types.

    Bare table names (no schema qualifier) are inferred to ``pg_catalog``
    when the name matches a known relation, otherwise to ``PUBLIC_SCHEMA``.
    information_schema requires an explicit qualifier — bare names like
    ``columns`` never resolve there (Codex round 1, finding #4).
    """
    result: dict[str, tuple[str, str]] = {}
    for alias, src in sources.items():
        if not isinstance(src, exp.Table):
            continue
        tbl_name = src.name.lower()
        db_part = src.args.get("db")
        schema: str | None = None
        if db_part is not None:
            schema_raw = db_part.name if hasattr(db_part, "name") else str(db_part)
            schema = schema_raw.lower()
        if schema is None:
            schema = (
                "pg_catalog" if tbl_name in _PG_CATALOG_RELATIONS else PUBLIC_SCHEMA
            )
        result[alias.lower()] = (schema, tbl_name)
    return result


def _resolve_column_table(
    *, col: exp.Column,
    scope_sources: dict[str, tuple[str, str]],
    column_type_index: ColumnTypeIndex,
) -> tuple[str, str] | None:
    """Resolve a Column node to ``(schema, table_name)`` via its owning
    scope's sources. Returns ``None`` if unresolvable (no scope match,
    ambiguous bare name, or table not in scope)."""
    table_q = (col.table or "").lower()
    db_q = (col.db or "").lower()
    if table_q:
        if db_q:
            return (db_q, table_q)
        if table_q in scope_sources:
            return scope_sources[table_q]
        return None
    name_lower = col.name.lower()
    matches: list[tuple[str, str]] = []
    for _alias, (schema, tbl) in scope_sources.items():
        if (schema, tbl, name_lower) in column_type_index:
            matches.append((schema, tbl))
    if len(matches) == 1:
        return matches[0]
    return None


def _is_tx_end(stmt: Expression) -> bool:
    if isinstance(stmt, (exp.Commit, exp.Rollback)):
        return True
    if isinstance(stmt, exp.Command) and str(stmt.this).upper() == "END":
        return True
    return False


def _no_op_command_complete(command_tag: str | None) -> bytes:
    if command_tag is None:
        return proto.encode_command_complete(command="SELECT", rows=0)
    return proto.encode_command_complete(
        command="BEGIN" if command_tag in ("BEGIN", "START TRANSACTION") else command_tag,
    )


def _engine_error_fields(exc: BaseException) -> tuple[str, str]:
    """Extract a Postgres SQLSTATE + terse message from an engine execution error.

    SQLAlchemy wraps the driver error (asyncpg/psycopg) in a ``DBAPIError``
    whose ``.orig`` carries the real ``sqlstate`` and the bare server message.
    Surfacing those lets a client see e.g. ``permission denied for table Item``
    (42501) instead of the full ``(sqlalchemy...) <class ...>: ... [SQL: ...]``
    Python repr. Walks ``.orig`` / ``__cause__`` / ``__context__`` and returns
    the first driver error exposing a 5-char SQLSTATE; falls back to XX000 plus
    ``str(exc)`` when none is found.
    """
    seen: set[int] = set()
    stack: list[BaseException | None] = [exc]
    while stack:
        cur = stack.pop()
        if cur is None or id(cur) in seen:
            continue
        seen.add(id(cur))
        code = getattr(cur, "sqlstate", None) or getattr(cur, "pgcode", None)
        if isinstance(code, str) and len(code) == 5:
            message = getattr(cur, "message", None) or str(cur)
            return code, message
        stack.extend([getattr(cur, "orig", None), cur.__cause__, cur.__context__])
    return proto.SQLSTATE_INTERNAL_ERROR, str(exc)


def _encode_value(value, oid: int, fmt: int) -> bytes | None:
    if fmt == proto.FORMAT_BINARY:
        return value_to_binary(value, oid)
    return value_to_text(value, oid)
