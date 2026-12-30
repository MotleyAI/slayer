"""Shared engine factory: the single ``get_engine(datasource)`` every engine-creating
path funnels through. Dialect-agnostic; cached by connection string + runtime fingerprint."""

from __future__ import annotations

import atexit
import contextlib
import hashlib
import logging
import os
import threading
import weakref
from collections import OrderedDict
from collections.abc import Generator, Iterator
from typing import Any

import sqlalchemy as sa
import sqlalchemy.event as sa_event
from sqlalchemy.engine.url import URL, make_url
from sqlalchemy.exc import ArgumentError, InvalidRequestError, NoSuchModuleError
from sqlalchemy.pool import ConnectionPoolEntry, QueuePool

from slayer.core.models import DatasourceConfig
from slayer.database import server_profiles
from slayer.database.errors import AuthenticationRefused, ConnectFailure, DatabaseUnavailable, StatementTimedOut
from slayer.sql import connection_policy
from slayer.sql.dialects import ca_files, dialect_for_ds_type, dialect_for_sa_backend
from slayer.sql.dialects.base import LocalDatabase, ServerProfile, SqlDialect, _digest
from slayer.sql.dialects.connection import MEMORY_DATABASE as _MEMORY_DB_NAME
from slayer.sql.dialects.drivers import load_driver

logger = logging.getLogger(__name__)


EngineCacheKey = tuple[str, str, str]

# LRU-ordered, bounded. Credential leg is a security boundary: with the secret out of the URL (BigQuery), two identities would otherwise share one engine.
_engine_cache: "OrderedDict[EngineCacheKey, sa.Engine]" = OrderedDict()

# Guards the lookup/move_to_end pair (reached from worker threads); never held across construction or dispose() (both do I/O).
_cache_lock = threading.Lock()

DEFAULT_MAX_CACHED_ENGINES = 64

MAX_CACHED_ENGINES_ENV = "SLAYER_MAX_CACHED_ENGINES"

# Each engine's connect limit, where its type bounds connecting.
_connect_limits: "weakref.WeakKeyDictionary[sa.Engine, float]" = weakref.WeakKeyDictionary()

# Engines disposed here; a holder re-resolves rather than keep using one.
_retired: "weakref.WeakSet[sa.Engine]" = weakref.WeakSet()


def _max_cached_engines() -> int:
    """Cache cap, defaulting on junk input. Read per call so it stays retunable."""
    raw = os.environ.get(MAX_CACHED_ENGINES_ENV)
    if raw is None:
        return DEFAULT_MAX_CACHED_ENGINES
    try:
        value = int(raw)
    except ValueError:
        logger.warning(
            "%s=%r is not an integer; using default %d.",
            MAX_CACHED_ENGINES_ENV, raw, DEFAULT_MAX_CACHED_ENGINES,
        )
        return DEFAULT_MAX_CACHED_ENGINES
    if value < 0:
        logger.warning(
            "%s=%d is negative; using default %d.",
            MAX_CACHED_ENGINES_ENV, value, DEFAULT_MAX_CACHED_ENGINES,
        )
        return DEFAULT_MAX_CACHED_ENGINES
    return value


def loggable_key(key: EngineCacheKey) -> str:
    """One log-safe digest of ``key``."""
    return _digest("\x00".join(key))


def _close_on_checkin(_dbapi_connection: Any, connection_record: ConnectionPoolEntry) -> None:
    """Close a connection of a retired engine as it is returned."""
    connection_record.invalidate()


def _dispose_quietly(*, engine: sa.Engine, reason: str) -> None:
    """Retire a sync engine: close idle connections now, every other one on return; log rather than raise.
    Keep secrets out of ``reason`` — it's logged."""
    try:
        _retired.add(engine)
        if not sa_event.contains(engine, "checkin", _close_on_checkin):
            sa_event.listen(engine, "checkin", _close_on_checkin)
    except Exception:
        logger.warning("Failed to retire engine (%s).", reason, exc_info=True)
    try:
        engine.dispose()
    except Exception:
        logger.warning("Failed to dispose engine (%s).", reason, exc_info=True)


def is_retired(engine: sa.Engine) -> bool:
    """Whether ``engine`` was disposed here: it pools nothing, so a holder should resolve a current one."""
    return engine in _retired


def _take_evictions_over_limit() -> list[sa.Engine]:
    """Pop LRU entries over the cap and RETURN them (callers hold ``_cache_lock``; dispose after releasing)."""
    limit = _max_cached_engines()
    evicted: list[sa.Engine] = []
    while len(_engine_cache) > limit:
        _, engine = _engine_cache.popitem(last=False)
        evicted.append(engine)
    return evicted


def _cache_key(datasource: DatasourceConfig, connection_string: str) -> EngineCacheKey:
    """Cache identity: URL digest + runtime fields + credentials (shared with ``_sql_client_cache_key``)."""
    return (
        hashlib.sha256(connection_string.encode("utf-8")).hexdigest(),
        _runtime_fingerprint(datasource),
        dialect_for_ds_type(datasource.type).credential_fingerprint(datasource),
    )


def _sql_client_cache_key(datasource: DatasourceConfig) -> EngineCacheKey:
    """A datasource's connection identity, from its resolved settings — delegates to :func:`_cache_key` so a memoized
    client can't disagree with the engine's creds."""
    connected = datasource.resolve_env_vars()
    return _cache_key(datasource=connected, connection_string=connected.get_connection_string())


ClientCacheKey = tuple[str, EngineCacheKey]


def client_cache_key(datasource: DatasourceConfig) -> ClientCacheKey:
    """A query engine's client-cache key: datasource name plus connection identity."""
    return (datasource.name, _sql_client_cache_key(datasource))


def _runtime_fingerprint(datasource: DatasourceConfig) -> str:
    """Fingerprint of runtime fields so datasources differing only in (e.g.) warehouse or ``transaction_pooler`` don't share an engine."""
    pooler = "pooler=1" if datasource.transaction_pooler else ""
    return "|".join(p for p in (_dialect_fingerprint(datasource), pooler) if p)


def _dialect_fingerprint(datasource: DatasourceConfig) -> str:
    """The connection fields the dialect builds an engine from, Snowflake's session fields and an in-memory
    database's name; ``""`` elsewhere."""
    fields = dialect_for_ds_type(datasource.type).engine_fingerprint(datasource)
    if fields:
        return f"fields={fields}"
    if datasource.type == "snowflake":
        parts = (
            ("wh", datasource.warehouse or ""),
            ("rl", datasource.role or ""),
            ("db", datasource.database or ""),
            ("sc", datasource.schema_name or ""),
        )
        return "|".join(f"{k}={v}" for k, v in parts)
    # An in-memory database is unique to its datasource: two ``:memory:`` sources
    # share one connection string, so the name must key them apart.
    if local_database(datasource.get_connection_string()).kind == "memory":
        return f"mem={datasource.name}"
    return ""


@contextlib.contextmanager
def _closing_on_failure(dbapi_connection: Any) -> Generator[None]:
    """Close a new connection whose connect-time step fails: the pool drops it without closing it."""
    try:
        yield
    except BaseException:
        with contextlib.suppress(Exception):
            dbapi_connection.close()
        raise


def _attach_session_overrides_listener(
    *,
    engine: sa.Engine,
    datasource: DatasourceConfig,
) -> None:
    """Apply ``apply_session_overrides`` once per new connection (the client refuses a stray ``USE``). Skipped when the hook is the no-op."""
    dialect = dialect_for_ds_type(datasource.type)
    base_method = SqlDialect.apply_session_overrides
    dialect_method = type(dialect).apply_session_overrides
    if dialect_method is base_method:
        return

    @sa_event.listens_for(engine, "connect", insert=dialect.session_overrides_first)
    def _slayer_session_overrides(dbapi_connection, _connection_record):
        with _closing_on_failure(dbapi_connection):
            dialect.apply_session_overrides(
                dbapi_connection=dbapi_connection,
                datasource=datasource,
            )


def _attach_register_udfs_for_dialect(*, engine: sa.Engine, dialect: SqlDialect) -> None:
    """Call ``register_udfs`` on every new connection, unless the dialect keeps the no-op base (SQLite needs median / percentile_cont / stddev / ... or generated SQL fails with ``no such function``)."""
    if type(dialect).register_udfs is SqlDialect.register_udfs:
        return

    @sa_event.listens_for(engine, "connect")
    def _slayer_register_udfs(dbapi_connection, _connection_record):
        with _closing_on_failure(dbapi_connection):
            dialect.register_udfs(dbapi_connection)


def _attach_register_udfs_listener(
    *,
    engine: sa.Engine,
    datasource: DatasourceConfig,
) -> None:
    """``_attach_register_udfs_for_dialect`` for a datasource's dialect."""
    _attach_register_udfs_for_dialect(
        engine=engine, dialect=dialect_for_ds_type(datasource.type),
    )


def _names_async_driver(url: URL) -> bool:
    """Whether ``url`` names an async driver (an unknown one is judged at engine build)."""
    try:
        return url.get_dialect().is_async
    except NoSuchModuleError:
        return False


def local_database(connection_string: str | URL) -> LocalDatabase:
    """Where ``connection_string`` keeps its database, as its backend's dialect reads the URL."""
    if connection_string == _MEMORY_DB_NAME:
        return LocalDatabase(kind="memory")
    try:
        url = make_url(connection_string)
    except ArgumentError:
        return LocalDatabase()
    return dialect_for_sa_backend(url.get_backend_name()).local_database(url)


def _is_in_memory_sqlite(connection_string: str) -> bool:
    """True iff the connection string is a SQLite in-memory database (URI forms included) on a sync driver;
    an async one goes to the engine build, which refuses it."""
    if connection_string == _MEMORY_DB_NAME:
        return True
    try:
        url = make_url(connection_string)
    except ArgumentError:
        return False
    if url.get_backend_name() != "sqlite" or _names_async_driver(url):
        return False
    return local_database(url).kind == "memory"


def refuse_missing_local_file(datasource: DatasourceConfig, connection_string: str) -> None:
    """Refuse a local database file that does not exist, before anything connects (and creates it)."""
    local = local_database(connection_string)
    if local.kind == "file" and local.path is not None and not os.path.exists(local.path):
        raise _missing_file(datasource, local.path)


def _missing_file(datasource: DatasourceConfig, path: str) -> DatabaseUnavailable:
    return DatabaseUnavailable(f"Datasource {datasource.name!r}: its database file {path!r} does not exist.")


class _OneThreadPool(QueuePool):
    """One connection, held by one thread at a time: a concurrent checkout waits; a nested one fails at once."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._holder: int | None = None

    def _do_get(self) -> ConnectionPoolEntry:
        if self._holder == threading.get_ident():
            raise InvalidRequestError(
                "nested checkout of the in-memory SQLite connection: this thread already holds it",
            )
        record = super()._do_get()
        self._holder = threading.get_ident()
        return record

    def _do_return_conn(self, record: ConnectionPoolEntry) -> None:
        self._holder = None
        super()._do_return_conn(record)


def build_in_memory_sqlite_engine(connection_string: str) -> sa.Engine:
    """The one in-memory SQLite engine builder: its one connection (the database) serves one thread at a time and
    lives until invalidated or disposed. Registers the SQLite UDFs on connect."""
    # make_url rejects bare ":memory:" — normalize to the scheme form first.
    if connection_string == _MEMORY_DB_NAME:
        connection_string = f"sqlite:///{_MEMORY_DB_NAME}"
    engine = sa.create_engine(
        connection_string,
        poolclass=_OneThreadPool,
        pool_size=1,
        max_overflow=0,
        connect_args={"check_same_thread": False},
    )
    _attach_register_udfs_for_dialect(
        engine=engine, dialect=dialect_for_ds_type("sqlite"),
    )
    return engine


def _dbapi_first_row(dbapi_connection: Any, sql: str) -> server_profiles.FirstRow:
    cursor = dbapi_connection.cursor()
    try:
        cursor.execute(sql)
        row = cursor.fetchone()
    finally:
        cursor.close()
    return None if row is None else tuple(row)


def _attach_read_only_listeners(
    *, engine: sa.Engine, datasource: DatasourceConfig, connection_string: str, dialect: SqlDialect,
) -> None:
    """Make every new connection read-only (its server profile read first where the dialect needs it), start
    each transaction read-only where the dialect does, and type a local database file vanishing before connect."""
    local = local_database(connection_string)
    if local.kind != "memory" and type(dialect).make_connection_read_only is not SqlDialect.make_connection_read_only:

        @sa_event.listens_for(engine, "connect", insert=True)  # ahead of the dialect's own first-connect statements
        def _slayer_read_only(dbapi_connection, _connection_record):
            def _apply(profile: ServerProfile) -> None:
                dialect.make_connection_read_only(dbapi_connection, profile=profile)

            with _closing_on_failure(dbapi_connection):
                profile = ServerProfile()
                if dialect.read_only_reads_profile:
                    profile = server_profiles.cached_profile(
                        engine=engine, dialect=dialect, on_base=_apply,
                        first_row=lambda sql: _dbapi_first_row(dbapi_connection, sql),
                    )
                _apply(profile)

    if dialect.begins_read_only(url=make_url(connection_string), datasource=datasource):

        @sa_event.listens_for(engine, "begin")
        def _slayer_begin_read_only(conn):
            dialect.begin_read_only(conn.connection.dbapi_connection)

    if local.kind == "file" and local.path is not None:
        path = local.path

        @sa_event.listens_for(engine, "handle_error")
        def _slayer_missing_database(context):
            if dialect.missing_database_error(context.original_exception):
                return _missing_file(datasource, path)
            return None


def _attach_connect_failure_listener(*, engine: sa.Engine, datasource: DatasourceConfig, dialect: SqlDialect) -> None:
    """Where the dialect bounds connecting: a failure to connect, a timed-out exchange, and refused credentials, as
    typed failures naming the datasource (and its connect limit)."""
    limit = dialect.connect_limit(datasource)
    if limit is None:
        return
    _connect_limits[engine] = limit
    _raise_driver_failures_as_dbapi_errors(engine)

    @sa_event.listens_for(engine, "handle_error")
    def _slayer_connect_failure(context):
        failure = context.original_exception
        if dialect.credentials_rejected(failure):
            return AuthenticationRefused(f"Datasource {datasource.name!r}: its credentials were refused: {failure}")
        connecting = context.connection is None
        if _timed_out(failure, through_causes=connecting):
            failed, reason = "did not answer", ConnectFailure.NO_ANSWER
        elif connecting:
            failed, reason = "could not connect", ConnectFailure.FAILED_TO_CONNECT
        else:
            return None
        return DatabaseUnavailable(
            f"Datasource {datasource.name!r} {failed} within its connect limit of {limit:g} seconds "
            f"(connect_timeout): {failure}",
            reason=reason, connect_limit=limit,
        )


def _attach_statement_timeout_listener(*, engine: sa.Engine, datasource: DatasourceConfig, dialect: SqlDialect) -> None:
    """A statement the server stopped at its timeout as ``StatementTimedOut``, which is not retried."""

    @sa_event.listens_for(engine, "handle_error")
    def _slayer_statement_timed_out(context):
        if dialect.statement_timed_out(context.original_exception):
            return StatementTimedOut(f"Datasource {datasource.name!r}: {context.original_exception}")
        return None


def connect_limit(engine: sa.Engine) -> float | None:
    """Seconds establishing one of ``engine``'s connections may take; ``None`` where nothing bounds it."""
    return _connect_limits.get(engine)


def _failure_chain(exc: BaseException) -> Iterator[BaseException]:
    """``exc`` and the failures beneath it: a Thrift transport's ``inner`` (its only link), else cause or context."""
    current: BaseException | None = exc
    for _ in range(5):
        if current is None:
            return
        yield current
        inner = getattr(current, "inner", None)
        current = inner if isinstance(inner, BaseException) else current.__cause__ or current.__context__


def _timed_out(exc: BaseException, *, through_causes: bool) -> bool:
    """Whether ``exc`` is a timeout, or (``through_causes``) was raised from one."""
    return any(isinstance(failure, TimeoutError) for failure in (_failure_chain(exc) if through_causes else (exc,)))


def _failure_text(exc: BaseException) -> str:
    """``exc``'s message and those of the failures beneath it (a transport error hides its TLS failure there)."""
    texts: list[str] = []
    for failure in _failure_chain(exc):
        text = str(failure)
        if text and text not in texts:
            texts.append(text)
    return ": ".join(texts) or type(exc).__name__


def _raise_driver_failures_as_dbapi_errors(engine: sa.Engine) -> None:
    """A connect failure the driver raises outside its DB-API errors (a Thrift transport's) as its
    ``OperationalError``, so ``handle_error`` sees it."""
    sa_dialect: Any = engine.dialect
    connect, dbapi = sa_dialect.connect, sa_dialect.loaded_dbapi

    def _connect(*cargs: Any, **cparams: Any) -> Any:
        try:
            return connect(*cargs, **cparams)
        except dbapi.Error:
            raise
        except Exception as exc:
            raise dbapi.OperationalError(_failure_text(exc)) from exc

    sa_dialect.connect = _connect


def _build_engine(*, datasource: DatasourceConfig, connection_string: str) -> sa.Engine:
    """Build a new engine (no cache). In-memory SQLite goes through its one builder; otherwise ``build_engine``, falling back to ``sa.create_engine`` when the dialect declines."""
    connection_policy.check_transaction_pooler_backend(datasource, url=connection_string)
    if _is_in_memory_sqlite(connection_string):
        return build_in_memory_sqlite_engine(connection_string)
    dialect = dialect_for_ds_type(datasource.type)
    load_driver(datasource, connection_string, dialect=dialect, is_async=False)
    refuse_missing_local_file(datasource, connection_string)
    engine = dialect.build_engine(datasource, connection_string=connection_string)
    if engine is None:
        engine = sa.create_engine(connection_string, **connection_policy.engine_kwargs(
            url=connection_string, dialect=dialect, datasource=datasource,
        ))
    try:
        _attach_register_udfs_listener(engine=engine, datasource=datasource)
        _attach_session_overrides_listener(engine=engine, datasource=datasource)
        _attach_read_only_listeners(
            engine=engine, datasource=datasource, connection_string=connection_string, dialect=dialect,
        )
        _attach_connect_failure_listener(engine=engine, datasource=datasource, dialect=dialect)
        if dialect.reports_statement_timeouts:
            _attach_statement_timeout_listener(engine=engine, datasource=datasource, dialect=dialect)
    except BaseException:
        _discard_unused(engine, reason="its build failed")
        raise
    return engine


def _discard_unused(engine: sa.Engine, *, reason: str) -> None:
    """Retire an engine nothing connects through, and free the files it holds."""
    _dispose_quietly(engine=engine, reason=reason)
    ca_files.release(engine)


def get_engine(datasource: DatasourceConfig) -> sa.Engine:
    """Return a cached engine, building on a miss. The cap is re-applied on hits too, so a lowered ``SLAYER_MAX_CACHED_ENGINES`` takes effect next call."""
    # Snapshot first: a credential rotation mid-build would cache an engine under a wrong fingerprint.
    snapshot = datasource.resolve_env_vars().model_copy()
    connection_string = snapshot.get_connection_string()
    cache_key = _cache_key(datasource=snapshot, connection_string=connection_string)
    with _cache_lock:
        cached = _engine_cache.get(cache_key)
        if cached is None:
            trimmed, reuse = [], False
        else:
            _engine_cache.move_to_end(cache_key)
            trimmed = _take_evictions_over_limit()
            # A cap of 0 trims the entry we just touched: fall through and rebuild.
            reuse = cache_key in _engine_cache
    for stale in trimmed:
        _dispose_quietly(engine=stale, reason="cache limit lowered")
    if reuse and cached is not None:
        return cached
    # Built outside the lock: construction does I/O and would queue everyone else behind it.
    engine = _build_engine(
        datasource=snapshot, connection_string=connection_string,
    )
    with _cache_lock:
        winner = _engine_cache.get(cache_key)
        if winner is not None:
            # Someone built it first; converge so one key never backs two live pools.
            _engine_cache.move_to_end(cache_key)
            loser, engine = engine, winner
        else:
            loser = None
            _engine_cache[cache_key] = engine
        evicted = _take_evictions_over_limit()
    if loser is not None:
        _discard_unused(loser, reason="lost a concurrent build race")
    for stale in evicted:
        _dispose_quietly(engine=stale, reason="evicted from engine cache")
    return engine


def holds_local_file(engine: sa.Engine) -> bool:
    """Whether ``engine``'s idle connections hold a local database file: a file-backed SQLite or DuckDB URL on a
    QueuePool (an in-memory database closes its live data when drained)."""
    return isinstance(engine.pool, QueuePool) and local_database(engine.url).kind == "file"


def release_idle(engine: sa.Engine) -> None:
    """Close a cached engine's idle local-file connections (freeing file locks) without disposing it: checked-out
    connections return to the same, still-owned pool; networked connections stay open."""
    try:
        if holds_local_file(engine):
            engine.pool.dispose()
    except Exception:
        logger.warning("Failed to release idle connections.", exc_info=True)


def invalidate_engine(datasource: DatasourceConfig) -> bool:
    """Drop and dispose the cached engine (returns whether one was cached) — creds are baked in at construction, so only eviction lets ``get_engine`` rebuild after a rotation/revocation."""
    snapshot = datasource.resolve_env_vars().model_copy()
    connection_string = snapshot.get_connection_string()
    cache_key = _cache_key(datasource=snapshot, connection_string=connection_string)
    with _cache_lock:
        evicted = _engine_cache.pop(cache_key, None)
    if evicted is None:
        return False
    _dispose_quietly(engine=evicted, reason=f"credentials rejected for '{datasource.name}'")
    return True


def reset_cache() -> None:
    """Discard and dispose every cached engine (teardown / test isolation).

    A checked-out connection keeps working and is closed on return.
    """
    with _cache_lock:
        dropped = list(_engine_cache.items())
        _engine_cache.clear()
    for key, engine in dropped:
        _dispose_quietly(engine=engine, reason=f"cache reset ({loggable_key(key)})")


def _forget_parent_pools() -> None:
    """In a forked child: a fresh cache lock (the parent's may be held), and inherited pools dropped without
    closing the parent's connections."""
    global _cache_lock
    _cache_lock = threading.Lock()
    for engine in _engine_cache.values():
        engine.dispose(close=False)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_forget_parent_pools)

atexit.register(reset_cache)
