"""Tests for the shared SQLAlchemy engine factory.

The factory itself is dialect-agnostic. Each dialect's ``SqlDialect``
strategy class carries the runtime hooks; this module covers:

* ``get_engine`` delegates to ``SqlDialect.build_engine``, falling back to
  ``sa.create_engine(connection_string)`` when the dialect returns None.
* The connect-event listener calls ``SqlDialect.apply_session_overrides``,
  but only when the dialect overrides the no-op base.
* Engine caching is keyed on connection_string + a runtime fingerprint so
  two snowflake datasources differing only in warehouse get different
  cached engines.
* ``SlayerSQLClient`` builds its engines through ``engine_factory``; no other
  production module opens a database (``tests/test_law_database_door.py``).
"""

import asyncio
import gc
import json
import logging
import os
import select
import signal
import sqlite3
import sys
import threading
import tempfile
import warnings
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa
from sqlalchemy.pool import QueuePool

from slayer.core.models import DatasourceConfig
from slayer.live_schema import schema_drift
from slayer.engine.query_engine import _sql_client_cache_key
from slayer.database import client as sql_client
from slayer.database import engine_factory
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import ServerProfile
from slayer.sql.dialects.drivers import load_driver
from slayer.sql.dialects.sqlite import SqliteDialect
from tests._engine_helpers import disposable_engine


def _existing_db(path: str | Path) -> str:
    """``path`` as an existing SQLite file: a missing local database file is refused."""
    Path(path).touch()
    return str(path)


def _tmp_db(name: str) -> str:
    return _existing_db(Path(tempfile.gettempdir()) / name)


class TestGetEngine:

    def test_postgres_uses_standard_create_engine(self) -> None:
        engine_factory.reset_cache()
        ds = DatasourceConfig(
            name="pg", type="postgres", host="h", username="u", password="p", database="db",  # NOSONAR(S2068) — test fixture; obvious placeholder value
        )
        eng = engine_factory.get_engine(ds)
        assert isinstance(eng, sa.Engine)
        assert eng.dialect.name == "postgresql"

    def test_sqlite_uses_standard_create_engine(self) -> None:
        engine_factory.reset_cache()
        ds = DatasourceConfig(name="lite", type="sqlite", database=":memory:")
        eng = engine_factory.get_engine(ds)
        assert isinstance(eng, sa.Engine)
        assert eng.dialect.name == "sqlite"

    def test_dialect_build_engine_takes_precedence(self) -> None:
        """When the dialect's ``build_engine`` returns a non-None engine,
        the factory uses it instead of falling back to ``sa.create_engine``."""
        engine_factory.reset_cache()
        ds = DatasourceConfig(name="sf", type="snowflake", connection_name="default")
        fake_engine = MagicMock()
        with patch(
            "slayer.sql.dialects.snowflake.SnowflakeDialect.build_engine",
            return_value=fake_engine,
        ) as build_mock:
            with patch.object(
                engine_factory, "_attach_session_overrides_listener",
            ):
                result = engine_factory.get_engine(ds)
        assert result is fake_engine
        assert build_mock.call_count == 1

    def test_dialect_build_engine_none_falls_through_to_create_engine(self) -> None:
        """When ``build_engine`` returns None, ``sa.create_engine`` runs
        with the connection_string."""
        engine_factory.reset_cache()
        ds = DatasourceConfig(
            name="pg", type="postgres", host="h", username="u", password="p", database="db",  # NOSONAR(S2068) — test fixture; obvious placeholder value
        )
        with patch("slayer.database.engine_factory.sa.create_engine") as create_engine_mock:
            fake = MagicMock()
            create_engine_mock.return_value = fake
            result = engine_factory.get_engine(ds)
        assert result is fake
        args, kwargs = create_engine_mock.call_args
        assert args[0].startswith("postgresql+psycopg://")
        assert "pool_pre_ping" not in kwargs


def _recording_listens_for(registered: list[tuple[str, str]]) -> Any:
    """A ``listens_for`` stand-in recording ``(event, listener name)`` for every registration."""
    def _listens_for(_target: Any, event: str, *_a: Any, **_k: Any) -> Any:
        def _register(fn: Any) -> Any:
            registered.append((event, fn.__name__))
            return fn
        return _register
    return _listens_for


class TestSessionOverridesListener:
    """The ``connect`` event listener wires ``apply_session_overrides``
    onto the engine — but only for dialects that override the base no-op."""

    def test_snowflake_engine_attaches_session_overrides_listener(self) -> None:
        """SnowflakeDialect overrides apply_session_overrides, so the
        listener must be registered."""
        engine_factory.reset_cache()
        ds = DatasourceConfig(
            name="sf", type="snowflake",
            connection_name="default", schema_name="MY_SCHEMA",
        )
        with patch(
            "slayer.sql.dialects.snowflake.SnowflakeDialect.build_engine",
            return_value=MagicMock(),
        ):
            # Warm-up: the driver's first import registers its own listeners.
            load_driver(ds, ds.get_connection_string(), dialect=dialect_for_ds_type(ds.type), is_async=False)
            registered: list[tuple[str, str]] = []
            with patch.object(engine_factory.sa_event, "listens_for") as listens_for_mock:
                listens_for_mock.side_effect = _recording_listens_for(registered)
                engine_factory.get_engine(ds)
        # Once per physical connection: ``connect``, not ``checkout``.
        assert [event for event, name in registered if name == "_slayer_session_overrides"] == ["connect"]

    def test_non_snowflake_engine_skips_session_overrides_listener(self) -> None:
        """Postgres / SQLite / etc. don't override apply_session_overrides,
        so no listener attaches."""
        engine_factory.reset_cache()
        ds = DatasourceConfig(
            name="pg", type="postgres",
            host="h", username="u", password="p", database="db",  # NOSONAR(S2068) — test fixture; obvious placeholder value
            warehouse="should_not_fire",
            role="should_not_fire",
        )
        registered: list[tuple[str, str]] = []
        with patch.object(engine_factory.sa_event, "listens_for") as listens_for_mock:
            listens_for_mock.side_effect = _recording_listens_for(registered)
            engine_factory.get_engine(ds)
        assert "_slayer_session_overrides" not in [name for _event, name in registered]

    def test_session_listener_invokes_dialect_apply_session_overrides(self) -> None:
        """When the engine opens a connection, the listener body must
        delegate to the dialect's ``apply_session_overrides``."""
        engine_factory.reset_cache()
        ds = DatasourceConfig(
            name="sf", type="snowflake",
            connection_name="default", schema_name="MY_SCHEMA",
        )
        with disposable_engine("sqlite:///:memory:") as real_engine:
            with patch(
                "slayer.sql.dialects.snowflake.SnowflakeDialect.build_engine",
                return_value=real_engine,
            ):
                with patch(
                    "slayer.sql.dialects.snowflake.SnowflakeDialect.apply_session_overrides",
                ) as apply_mock:
                    engine = engine_factory.get_engine(ds)
                    with engine.connect() as _:
                        pass  # NOSONAR(S108) — empty body is intentional; opening fires the connect-event listener under test
        assert apply_mock.call_count >= 1
        # Listener calls ``apply_session_overrides(dbapi_connection=..., datasource=...)``
        # by name; the datasource is the kwarg, not a positional arg.
        #
        # It receives the snapshot ``get_engine`` took, not the caller's object.
        # That is deliberate: warehouse / role / database / schema_name are all
        # in this engine's cache-key fingerprint, so the USE statements have to
        # keep matching the values it was admitted under.
        applied = apply_mock.call_args.kwargs["datasource"]
        assert applied is not ds
        assert applied == ds


class _FailingSqlite(SqliteDialect):
    """A connect-time step that the server refuses."""

    def register_udfs(self, dbapi_connection: Any) -> None:
        raise RuntimeError("refused")

    def make_connection_read_only(self, dbapi_connection: Any, *, profile: ServerProfile) -> None:
        raise RuntimeError("refused")


def _attach_failing_step(step: str, *, engine: sa.Engine, url: str) -> None:
    if step == "session":
        ds = DatasourceConfig(name="o", type="oracle", host="h", username="u", password="p", sid="X",  # NOSONAR(S2068) — test fixture
                              schema_name="sales")
        engine_factory._attach_session_overrides_listener(engine=engine, datasource=ds)
    elif step == "udfs":
        engine_factory._attach_register_udfs_for_dialect(engine=engine, dialect=_FailingSqlite())
    else:
        ds = DatasourceConfig(name="lite", type="sqlite", database=url.removeprefix("sqlite:///"))
        engine_factory._attach_read_only_listeners(
            engine=engine, datasource=ds, connection_string=url, dialect=_FailingSqlite(),
        )


@pytest.mark.parametrize("step", ["session", "udfs", "read_only"])
def test_a_failed_connect_step_closes_the_new_connection(tmp_path: Path, step: str) -> None:
    url = f"sqlite:///{_existing_db(tmp_path / 'db.sqlite')}"
    with disposable_engine(url) as engine:
        _attach_failing_step(step, engine=engine, url=url)
        sa_dialect: Any = engine.dialect
        real_connect, opened = sa_dialect.connect, []

        def _connect(*cargs: Any, **cparams: Any) -> Any:
            opened.append(real_connect(*cargs, **cparams))
            return opened[-1]

        sa_dialect.connect = _connect
        with pytest.raises(Exception):  # noqa: B017 — each step raises its own type
            engine.connect()
    (connection,) = opened
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connection.execute("SELECT 1")


class TestCacheKeying:

    def test_same_datasource_returns_same_engine(self) -> None:
        engine_factory.reset_cache()
        ds = DatasourceConfig(
            name="pg", type="postgres", host="h", username="u", password="p", database="db",  # NOSONAR(S2068) — test fixture; obvious placeholder value
        )
        eng1 = engine_factory.get_engine(ds)
        eng2 = engine_factory.get_engine(ds)
        assert eng1 is eng2

    def test_different_connection_names_get_different_engines(self) -> None:
        pytest.importorskip("snowflake.connector")
        pytest.importorskip("snowflake.sqlalchemy")
        engine_factory.reset_cache()
        ds_a = DatasourceConfig(name="sf_a", type="snowflake", connection_name="profile_a")
        ds_b = DatasourceConfig(name="sf_b", type="snowflake", connection_name="profile_b")
        with patch(
            "slayer.sql.dialects.snowflake.SnowflakeDialect.build_engine",
            side_effect=[MagicMock(), MagicMock()],
        ):
            with patch.object(engine_factory, "_attach_session_overrides_listener"):
                eng_a = engine_factory.get_engine(ds_a)
                eng_b = engine_factory.get_engine(ds_b)
        assert eng_a is not eng_b

    def test_different_warehouses_get_different_engines(self) -> None:
        """Two datasources with the same connection_name but different
        warehouses MUST NOT share a cached engine — the connect listener
        would otherwise apply the wrong USE WAREHOUSE."""
        pytest.importorskip("snowflake.connector")
        engine_factory.reset_cache()
        ds_a = DatasourceConfig(
            name="sf", type="snowflake", connection_name="default", warehouse="WH_A",
        )
        ds_b = DatasourceConfig(
            name="sf", type="snowflake", connection_name="default", warehouse="WH_B",
        )
        with patch(
            "slayer.sql.dialects.snowflake.SnowflakeDialect.build_engine",
            side_effect=[MagicMock(), MagicMock()],
        ):
            with patch.object(engine_factory, "_attach_session_overrides_listener"):
                eng_a = engine_factory.get_engine(ds_a)
                eng_b = engine_factory.get_engine(ds_b)
        assert eng_a is not eng_b


class TestCallSiteMigration:
    """Plan item: every direct ``sa.create_engine(connection_string)``
    call site in production code was migrated to
    ``engine_factory.get_engine``. These tests pin the migration at each
    call site by source-reference (importable from engine_factory) — a
    full mock-based call site test is heavier than this checkpoint
    needs to be.
    """

    def test_schema_drift_uses_engine_factory(self) -> None:
        source = open(schema_drift.__file__).read()
        assert "engine_factory.get_engine" in source or "from slayer.database.engine_factory" in source

    def test_sql_client_uses_engine_factory_for_engine_creation(self) -> None:
        source = open(sql_client.__file__).read()
        assert "engine_factory" in source


class TestCredentialKeying:
    """The credential leg of the cache key. Without it, two callers who differ
    only in *who they authenticate as* share one engine."""

    @staticmethod
    def _bq(name: str, credentials_json: str | None) -> DatasourceConfig:
        return DatasourceConfig(
            name=name, type="bigquery",
            connection_string="bigquery://proj/dset",
            credentials_json=credentials_json,
        )

    def test_same_url_different_credentials_get_different_keys(self) -> None:
        alice = self._bq("bq", '{"type": "service_account", "client_email": "alice@x"}')
        bob = self._bq("bq", '{"type": "service_account", "client_email": "bob@x"}')
        conn = "bigquery://proj/dset"
        assert engine_factory._cache_key(alice, conn) != engine_factory._cache_key(bob, conn)

    def test_key_carries_no_secret_material(self) -> None:
        secret = "super-secret-private-key"
        ds = self._bq("bq", '{"type": "service_account", "private_key": "%s"}' % secret)
        key = engine_factory._cache_key(ds, "bigquery://proj/dset")
        assert secret not in "".join(key)

    def test_credential_free_datasource_keeps_empty_leg(self) -> None:
        ds = DatasourceConfig(name="pg", type="postgres", host="h", database="db")
        key = engine_factory._cache_key(ds, ds.get_connection_string())
        assert key[2] == ""

    def test_query_engine_agrees_with_factory(self) -> None:
        """The two caches must key identically, or a caller can be handed a
        client whose engine was built for someone else's credentials."""
        ds = self._bq("bq", '{"type": "service_account", "client_email": "alice@x"}')
        assert _sql_client_cache_key(ds) == engine_factory._cache_key(
            ds, ds.get_connection_string(),
        )


class TestCacheBounding:
    """Per-identity keys make cardinality track users, not datasources — so the
    cache must be bounded and evictions must release their pools."""

    @staticmethod
    def _lite(n: int) -> DatasourceConfig:
        return DatasourceConfig(name=f"lite{n}", type="sqlite", database=_tmp_db(f"slayer-cache-{n}.db"))

    def test_cache_evicts_least_recently_used_over_limit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        engine_factory.reset_cache()
        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "2")
        first, second, third = (self._lite(i) for i in range(3))
        engine_factory.get_engine(first)
        engine_factory.get_engine(second)
        engine_factory.get_engine(third)
        assert len(engine_factory._engine_cache) == 2
        cached = list(engine_factory._engine_cache)
        assert engine_factory._cache_key(first, first.get_connection_string()) not in cached
        engine_factory.reset_cache()

    def test_reuse_refreshes_recency(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A hit must move the entry to the MRU end, else the cap degenerates
        into FIFO and evicts the hottest engine."""
        engine_factory.reset_cache()
        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "2")
        first, second, third = (self._lite(i) for i in range(3))
        engine_factory.get_engine(first)
        engine_factory.get_engine(second)
        engine_factory.get_engine(first)   # first is now most-recently used
        engine_factory.get_engine(third)
        remaining = list(engine_factory._engine_cache)
        assert engine_factory._cache_key(first, first.get_connection_string()) in remaining
        assert engine_factory._cache_key(second, second.get_connection_string()) not in remaining
        engine_factory.reset_cache()

    def test_eviction_disposes_the_engine(self, monkeypatch: pytest.MonkeyPatch) -> None:
        engine_factory.reset_cache()
        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "1")
        first, second = self._lite(0), self._lite(1)
        evicted = engine_factory.get_engine(first)
        with patch.object(evicted, "dispose") as disposed:
            engine_factory.get_engine(second)
        disposed.assert_called_once()
        engine_factory.reset_cache()

    def test_dispose_failure_does_not_break_caching(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A pool that refuses to close must not take the factory with it."""
        engine_factory.reset_cache()
        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "1")
        first, second = self._lite(0), self._lite(1)
        stuck = engine_factory.get_engine(first)
        with patch.object(stuck, "dispose", side_effect=RuntimeError("pool stuck")):
            assert isinstance(engine_factory.get_engine(second), sa.Engine)
        engine_factory.reset_cache()

    def test_lowering_the_limit_trims_on_the_next_hit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Trimming only on insert leaves the cache oversized until the next
        miss."""
        engine_factory.reset_cache()
        sources = [self._lite(i) for i in range(4)]
        for ds in sources:
            engine_factory.get_engine(ds)
        assert len(engine_factory._engine_cache) == 4

        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "2")
        # A pure hit — no miss to piggyback the trim on.
        hot = sources[-1]
        assert engine_factory.get_engine(hot) is not None
        assert len(engine_factory._engine_cache) == 2
        # The entry just touched is the most-recently-used, so it survives.
        assert engine_factory._cache_key(
            datasource=hot, connection_string=hot.get_connection_string(),
        ) in engine_factory._engine_cache
        engine_factory.reset_cache()

    def test_hit_trim_disposes_outside_the_lock(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``dispose()`` does I/O, so it must not run under the lock."""
        engine_factory.reset_cache()
        cold, hot = self._lite(0), self._lite(1)
        engine_factory.get_engine(cold)
        engine_factory.get_engine(hot)

        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "1")
        held: list[bool] = []

        def record_lock_state(*, engine, reason):
            held.append(engine_factory._cache_lock.locked())

        with patch.object(engine_factory, "_dispose_quietly", side_effect=record_lock_state):
            engine_factory.get_engine(hot)
        assert held == [False], "disposal ran while holding the cache lock"
        engine_factory.reset_cache()

    def test_zero_limit_bypasses_reuse_on_a_hit(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """With caching off, an already-cached key must be dropped and rebuilt,
        not handed back moments before we dispose it."""
        engine_factory.reset_cache()
        ds = self._lite(0)
        first = engine_factory.get_engine(ds)
        assert len(engine_factory._engine_cache) == 1

        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "0")
        second = engine_factory.get_engine(ds)
        assert second is not first, "a zero cap must not reuse the cached engine"
        assert len(engine_factory._engine_cache) == 0
        engine_factory.reset_cache()

    @pytest.mark.parametrize(argnames="raw", argvalues=["nonsense", "-1", ""])
    def test_bad_limit_env_falls_back_to_default(self, monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, raw)
        assert engine_factory._max_cached_engines() == engine_factory.DEFAULT_MAX_CACHED_ENGINES

    def test_zero_limit_disables_caching(self, monkeypatch: pytest.MonkeyPatch) -> None:
        engine_factory.reset_cache()
        monkeypatch.setenv(engine_factory.MAX_CACHED_ENGINES_ENV, "0")
        engine_factory.get_engine(self._lite(0))
        assert len(engine_factory._engine_cache) == 0


class TestInvalidateEngine:
    """Credentials baked into an engine can be revoked out from under it, and
    retrying through the cache then fails forever unless something evicts."""

    @staticmethod
    def _lite() -> DatasourceConfig:
        return DatasourceConfig(name="lite", type="sqlite", database=_tmp_db("slayer-invalidate.db"))

    def test_invalidate_removes_and_disposes(self) -> None:
        engine_factory.reset_cache()
        ds = self._lite()
        engine = engine_factory.get_engine(ds)
        with patch.object(engine, "dispose") as disposed:
            assert engine_factory.invalidate_engine(ds) is True
        disposed.assert_called_once()
        assert engine_factory._cache_key(ds, ds.get_connection_string()) not in engine_factory._engine_cache

    def test_invalidate_is_a_noop_when_uncached(self) -> None:
        engine_factory.reset_cache()
        assert engine_factory.invalidate_engine(self._lite()) is False

    def test_next_get_engine_rebuilds(self) -> None:
        engine_factory.reset_cache()
        ds = self._lite()
        before = engine_factory.get_engine(ds)
        engine_factory.invalidate_engine(ds)
        assert engine_factory.get_engine(ds) is not before
        engine_factory.reset_cache()


class TestLogSafety:
    """Cache keys carry the connection string, password and all. None of it may
    reach a log line."""

    @staticmethod
    def _pg_with_password(password: str) -> DatasourceConfig:
        return DatasourceConfig(
            name="pg", type="postgres", host="h", username="u",
            password=password, database="db",
        )

    def test_loggable_key_hides_the_connection_string(self) -> None:
        secret = "hunter2-plaintext"  # NOSONAR(S2068) — test fixture
        ds = self._pg_with_password(secret)
        key = engine_factory._cache_key(
            datasource=ds, connection_string=ds.get_connection_string(),
        )
        assert secret not in key[0], "the raw key holds the URL only as a digest"
        rendered = engine_factory.loggable_key(key)
        for fragment in (secret, "u", "postgresql://"):
            assert fragment not in rendered

    @pytest.mark.parametrize(
        ("fields", "secrets"),
        [
            (dict(type="postgres", connection_string="postgresql://u:url-PASSWORD-1@h/db"), ["url-PASSWORD-1"]),
            (dict(type="postgres", host="h", username="u", password="p@ss/w:rd", database="db"),
             ["p@ss/w:rd", "p%40ss%2Fw%3Ard"]),
            (dict(type="postgres", connection_string="postgresql://u:p%40ss%2Fw%3Ard@h/db"),
             ["p@ss/w:rd", "p%40ss%2Fw%3Ard"]),
            (dict(type="databricks", connection_string="databricks://h?http_path=/x&access_token=query-TOKEN-2"),
             ["query-TOKEN-2"]),
            (dict(type="databricks", host="h", http_path="/x", client_id="id", client_secret="client-SECRET-3"),
             ["client-SECRET-3"]),
            (dict(type="spark", host="h", username="u", tls=True, ca_certificate="ca-PEM-4"), ["ca-PEM-4"]),
        ],
        ids=["url-password", "field-password", "url-encoded-password", "query-token", "client-secret",
             "ca-certificate"],
    )
    def test_no_part_of_the_key_holds_a_secret(self, fields: dict, secrets: list[str]) -> None:
        ds = DatasourceConfig(name="d", **fields)
        key = engine_factory._cache_key(datasource=ds, connection_string=ds.get_connection_string())
        for secret in secrets:
            assert secret not in repr(key)
            assert all(secret not in member for member in key)
            assert secret not in repr(engine_factory.client_cache_key(ds))

    def test_the_key_holds_no_part_of_the_url(self) -> None:
        ds = DatasourceConfig(name="d", type="postgres", connection_string="postgresql://alice:pw@db.internal/sales")
        key = engine_factory._cache_key(datasource=ds, connection_string=ds.get_connection_string())
        for fragment in ("postgresql://", "alice", "db.internal"):
            assert fragment not in repr(key)

    def test_the_url_still_tells_datasources_apart(self) -> None:
        def key(url: str) -> engine_factory.EngineCacheKey:
            ds = DatasourceConfig(name="d", type="postgres", connection_string=url)
            return engine_factory._cache_key(datasource=ds, connection_string=ds.get_connection_string())

        first, again = key("postgresql://u:a@h/db"), key("postgresql://u:a@h/db")
        assert first == again
        assert first != key("postgresql://u:b@h/db")
        assert first != key("postgresql://u:a@h/other")

    def test_loggable_key_is_stable_and_distinguishing(self) -> None:
        """Same credentials -> same id, different -> different, so log lines
        stay correlatable."""
        alice = self._pg_with_password("alice-pw")  # NOSONAR(S2068) — test fixture
        # A separate object carrying the same values: the id must follow the
        # credentials, not the identity of the config object.
        alice_again = self._pg_with_password("alice-pw")  # NOSONAR(S2068) — test fixture
        bob = self._pg_with_password("bob-pw")  # NOSONAR(S2068) — test fixture

        def log_id(ds):
            return engine_factory.loggable_key(engine_factory._cache_key(
                datasource=ds, connection_string=ds.get_connection_string(),
            ))

        assert log_id(alice) == log_id(alice_again)
        assert log_id(alice) != log_id(bob)

    def test_reset_disposal_reason_carries_no_credentials(self) -> None:
        """``reset_cache()`` builds its reason from the cache key, and
        ``_dispose_quietly`` logs that when ``dispose()`` raises."""
        secret = "reset-time-secret"  # NOSONAR(S2068) — test fixture
        engine_factory.reset_cache()
        engine_factory.get_engine(self._pg_with_password(secret))
        reasons: list[str] = []
        with patch.object(
            engine_factory, "_dispose_quietly",
            side_effect=lambda *, engine, reason: reasons.append(reason),
        ):
            engine_factory.reset_cache()
        assert reasons, "precondition: disposal ran"
        assert not any(secret in reason for reason in reasons), reasons


class TestResetCacheDisposal:

    def test_reset_always_disposes(self) -> None:
        """Every held engine is disposed exactly once and the cache ends empty."""
        engine_factory.reset_cache()
        a = DatasourceConfig(name="a", type="sqlite", database=_tmp_db("slayer-reset-a.db"))
        b = DatasourceConfig(name="b", type="sqlite", database=_tmp_db("slayer-reset-b.db"))
        ea, eb = engine_factory.get_engine(a), engine_factory.get_engine(b)
        assert ea is not eb
        with patch.object(ea, "dispose") as ea_disposed, \
                patch.object(eb, "dispose") as eb_disposed:
            engine_factory.reset_cache()
        ea_disposed.assert_called_once()
        eb_disposed.assert_called_once()
        assert len(engine_factory._engine_cache) == 0

    def test_checked_out_connection_finishes_after_reset(self) -> None:
        """A connection in use across a reset keeps working and is closed when returned."""
        engine_factory.reset_cache()
        ds = DatasourceConfig(name="lite", type="sqlite", database=_tmp_db("slayer-reset-live.db"))
        conn = engine_factory.get_engine(ds).connect()
        held = conn.connection.driver_connection
        assert held is not None
        try:
            engine_factory.reset_cache()
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        finally:
            conn.close()
        closed = TestReleaseIdle._is_closed(held)
        held.close()
        assert closed, "the returned connection stayed open in the disposed engine's pool"
        engine_factory.reset_cache()


class TestReleaseIdle:
    """Non-owners free idle connections through the factory; they never dispose its engines."""

    @staticmethod
    def _is_closed(dbapi_conn: Any) -> bool:
        try:
            dbapi_conn.total_changes  # noqa: B018 - raises once closed
        except sqlite3.ProgrammingError:
            return True
        return False

    @staticmethod
    async def _drift_probe(ds: DatasourceConfig) -> None:
        """Drift's connectivity check through a client, then its release."""
        client = sql_client.SlayerSQLClient(datasource=ds)
        await client.ping()
        await client.aclose()

    def test_release_closes_idle_connections_and_keeps_the_engine_usable(self, tmp_path) -> None:
        engine_factory.reset_cache()
        engine = engine_factory.get_engine(DatasourceConfig(name="f", type="sqlite", database=_existing_db(tmp_path / "f.db")))
        try:
            with engine.connect() as conn:
                idle = conn.connection.driver_connection
            engine_factory.release_idle(engine)
            assert self._is_closed(idle)
            with engine.connect() as conn:
                assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        finally:
            engine_factory.reset_cache()

    def test_drift_release_mid_checkout_leaves_no_orphaned_connection(self, tmp_path) -> None:
        """A drift probe releasing the shared engine while another caller holds a connection must not orphan it."""
        engine_factory.reset_cache()
        ds = DatasourceConfig(name="f", type="sqlite", database=_existing_db(tmp_path / "f.db"))
        engine = engine_factory.get_engine(ds)
        try:
            with engine.connect() as conn:
                held = conn.connection.driver_connection
                asyncio.run(self._drift_probe(ds))
        finally:
            engine_factory.reset_cache()
        gc.collect()
        assert self._is_closed(held), "the connection was returned to an orphaned pool"

    @pytest.mark.parametrize("db_type", ["sqlite", "duckdb"])
    def test_release_spares_an_in_memory_database(self, db_type: str) -> None:
        engine_factory.reset_cache()
        engine = engine_factory.get_engine(DatasourceConfig(name="m", type=db_type, database=":memory:"))
        try:
            with engine.connect() as conn:
                conn.exec_driver_sql("CREATE TABLE kept (v INTEGER)")
                conn.commit()
            engine_factory.release_idle(engine)
            with engine.connect() as conn:
                assert conn.exec_driver_sql("SELECT count(*) FROM kept").scalar() == 0
        finally:
            engine_factory.reset_cache()


class TestCacheConcurrency:
    """Engines are reached from worker threads as well as the event loop, so
    read/bump/insert needs one lock around it."""

    @staticmethod
    def _lite(n: int) -> DatasourceConfig:
        return DatasourceConfig(name=f"lite{n}", type="sqlite", database=_tmp_db(f"slayer-conc-{n}.db"))

    @staticmethod
    def _join_all(threads: list[threading.Thread], *, timeout: float = 10.0) -> None:
        """Join every worker and fail if any is still running.

        ``join(timeout=...)`` returns silently on a deadlocked worker, so
        without this the test would pass on the one failure mode a lock
        introduces. Workers are daemons, so a deadlock trips the assertion
        rather than hanging pytest.
        """
        for thread in threads:
            thread.join(timeout=timeout)
        stuck = [t.name for t in threads if t.is_alive()]
        assert not stuck, f"workers still running after {timeout}s (deadlock?): {stuck}"

    def test_concurrent_misses_yield_one_shared_engine(self) -> None:
        """Two threads missing on one key must converge on a single pool, and
        the loser must be disposed rather than orphaned."""
        engine_factory.reset_cache()
        ds = self._lite(0)
        built: list[sa.Engine] = []
        gate = threading.Barrier(2)
        real_build = engine_factory._build_engine

        def slow_build(**kwargs):
            gate.wait(timeout=5)      # force both threads past the first lookup
            engine = real_build(**kwargs)
            built.append(engine)
            return engine

        results: list[sa.Engine] = []
        with (
            patch.object(engine_factory, "_build_engine", side_effect=slow_build),
            patch.object(engine_factory, "_dispose_quietly") as dispose,
        ):
            threads = [
                threading.Thread(
                    target=lambda: results.append(engine_factory.get_engine(ds)),
                    daemon=True,
                )
                for _ in range(2)
            ]
            for t in threads:
                t.start()
            self._join_all(threads)

            assert len(built) == 2, "both threads should have raced past the lookup"
            assert results[0] is results[1], "callers must converge on one engine"
            assert len(engine_factory._engine_cache) == 1
            # The build the cache didn't keep. Leaving it undisposed is the
            # pool leak the double-check exists to prevent, so assert on the
            # engine identity — not on the log-facing reason string.
            loser = next(engine for engine in built if engine is not results[0])
            dispose.assert_called_once()
            assert dispose.call_args.kwargs["engine"] is loser

        engine_factory.reset_cache()

    def test_invalidate_racing_a_lookup_does_not_raise(self) -> None:
        """Pre-lock, an invalidate landing between ``get`` and ``move_to_end``
        raised KeyError."""
        engine_factory.reset_cache()
        sources = [self._lite(i) for i in range(4)]
        for ds in sources:
            engine_factory.get_engine(ds)

        errors: list[BaseException] = []
        stop = threading.Event()

        def hammer(fn):
            try:
                while not stop.is_set():
                    for ds in sources:
                        fn(ds)
            except BaseException as exc:  # noqa: BLE001 — the point is to catch anything
                errors.append(exc)

        threads = [
            threading.Thread(target=hammer, args=(engine_factory.get_engine,), daemon=True),
            threading.Thread(target=hammer, args=(engine_factory.invalidate_engine,), daemon=True),
        ]
        for t in threads:
            t.start()
        stop.wait(timeout=1.0)
        stop.set()
        self._join_all(threads)

        assert not errors, f"concurrent access raised: {errors[:3]}"
        engine_factory.reset_cache()


class TestConfigSnapshot:
    """``DatasourceConfig`` is mutable, and the build sits between the cache key
    and the dialect's second read of the credentials — hence the snapshot."""

    @staticmethod
    def _oauth_ds(refresh_token: str) -> DatasourceConfig:
        return DatasourceConfig(
            name="bq", type="bigquery", connection_string="bigquery://proj/dset",
            oauth_credentials_json=json.dumps({
                "type": "authorized_user",  # NOSONAR(S2068) — placeholder grant
                "refresh_token": refresh_token,
                "client_id": "cid",
                "client_secret": "csecret",
            }),
        )

    def test_rotation_mid_build_cannot_desync_key_from_engine(self) -> None:
        """A refresh landing mid-build must not leave the engine cached under a
        fingerprint describing the *other* credentials."""
        engine_factory.reset_cache()
        ds = self._oauth_ds("before")
        key_for_before = engine_factory._cache_key(
            datasource=ds, connection_string="bigquery://proj/dset",
        )
        seen: dict = {}

        def rotate_then_build(*, datasource, connection_string):
            # Stands in for a concurrent token refresh mutating the caller's
            # config while we are inside _build_engine.
            ds.oauth_credentials_json = json.dumps({"refresh_token": "after"})
            seen["oauth"] = datasource.oauth_credentials_json
            return MagicMock(spec=sa.Engine)

        with patch.object(engine_factory, "_build_engine", side_effect=rotate_then_build):
            engine_factory.get_engine(ds)

        assert list(engine_factory._engine_cache) == [key_for_before]
        # The decisive assertion: the build saw the credentials that key
        # describes. Without the snapshot it would have seen "after" while the
        # entry sat under the "before" key.
        assert json.loads(seen["oauth"])["refresh_token"] == "before"
        engine_factory.reset_cache()

    def test_caller_mutation_does_not_leak_into_the_cached_engine(self) -> None:
        """Mutating after the call is self-correcting: the next lookup keys off
        the new credentials, misses, and rebuilds."""
        engine_factory.reset_cache()
        ds = self._oauth_ds("before")
        with patch.object(
            engine_factory, "_build_engine",
            side_effect=lambda **_: MagicMock(spec=sa.Engine),
        ):
            first = engine_factory.get_engine(ds)
            ds.oauth_credentials_json = json.dumps({"refresh_token": "after"})
            second = engine_factory.get_engine(ds)
        assert first is not second, "rotated credentials must not reuse the old engine"
        assert len(engine_factory._engine_cache) == 2
        engine_factory.reset_cache()

    def test_snapshot_is_detached_from_the_callers_object(self) -> None:
        """Every field is scalar, so a shallow copy already detaches. Add a
        mutable field and this is where the assumption breaks."""
        ds = self._oauth_ds("before")
        snapshot = ds.model_copy()
        ds.oauth_credentials_json = "mutated"
        ds.warehouse = "mutated"
        assert snapshot.oauth_credentials_json != "mutated"
        assert snapshot.warehouse != "mutated"

    def test_invalidate_keys_off_a_snapshot_not_the_caller_object(self) -> None:
        """``invalidate_engine`` must key off a detached snapshot like
        ``get_engine`` does, so a rotation between its two reads can't desync
        the key from the cached entry and leave the poisoned engine behind."""
        engine_factory.reset_cache()
        ds = self._oauth_ds("before")
        with patch.object(
            engine_factory, "_build_engine",
            side_effect=lambda **_: MagicMock(spec=sa.Engine),
        ):
            engine_factory.get_engine(ds)

        seen: dict = {}
        real_cache_key = engine_factory._cache_key

        def spy_cache_key(*, datasource, connection_string):
            seen["is_caller"] = datasource is ds
            return real_cache_key(
                datasource=datasource, connection_string=connection_string
            )

        with patch.object(engine_factory, "_cache_key", side_effect=spy_cache_key):
            evicted = engine_factory.invalidate_engine(ds)

        assert evicted is True
        assert seen["is_caller"] is False
        engine_factory.reset_cache()

    def test_session_overrides_listener_is_insulated_from_later_mutation(self) -> None:
        """The listener fires on every new connection for the life of the engine. It
        must keep applying the fields this engine was cached under, not whatever
        the caller's config says later — those fields *are* its cache key."""
        pytest.importorskip("snowflake.connector")
        pytest.importorskip("snowflake.sqlalchemy")
        engine_factory.reset_cache()
        ds = DatasourceConfig(
            name="sf", type="snowflake", connection_name="default", warehouse="WH_AT_BUILD",
        )
        with disposable_engine("sqlite:///:memory:") as real_engine:
            with (
                patch(
                    "slayer.sql.dialects.snowflake.SnowflakeDialect.build_engine",
                    return_value=real_engine,
                ),
                patch(
                    "slayer.sql.dialects.snowflake.SnowflakeDialect.apply_session_overrides",
                ) as apply_mock,
            ):
                engine = engine_factory.get_engine(ds)
                ds.warehouse = "WH_MUTATED_AFTER"
                with engine.connect() as _:
                    pass  # NOSONAR(S108) — opening fires the connect listener
        assert apply_mock.call_args.kwargs["datasource"].warehouse == "WH_AT_BUILD"
        engine_factory.reset_cache()


_ON_313 = sys.version_info >= (3, 13)


def _in_worker(fn):
    """Run ``fn`` on a worker thread, re-raise its exception, assert it finished."""
    box: dict[str, object] = {}

    def run() -> None:
        try:
            box["value"] = fn()
        except BaseException as exc:  # re-raised on the caller thread below
            box["error"] = exc

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(timeout=5)
    assert not thread.is_alive(), "worker thread did not finish"
    if "error" in box:
        raise box["error"]  # type: ignore[misc]
    return box.get("value")


def _assert_one_slot_pool(engine: sa.Engine) -> None:
    pool = engine.pool
    assert isinstance(pool, QueuePool), pool
    assert (pool.size(), pool._max_overflow) == (1, 0)


class TestInMemorySqliteBuilder:
    """The factory's single in-memory SQLite builder."""

    def test_builder_uses_one_slot_pool(self) -> None:
        engine = engine_factory.build_in_memory_sqlite_engine("sqlite:///:memory:")
        try:
            _assert_one_slot_pool(engine)
        finally:
            engine.dispose()

    def test_builder_normalizes_bare_memory(self) -> None:
        engine = engine_factory.build_in_memory_sqlite_engine(":memory:")
        try:
            _assert_one_slot_pool(engine)
        finally:
            engine.dispose()

    def test_builder_registers_udfs(self) -> None:
        engine = engine_factory.build_in_memory_sqlite_engine(":memory:")
        try:
            with engine.connect() as conn:
                conn.exec_driver_sql("CREATE TABLE t (v REAL)")
                conn.exec_driver_sql("INSERT INTO t VALUES (1), (2), (3)")
                assert conn.exec_driver_sql("SELECT median(v) FROM t").scalar() == 2.0
        finally:
            engine.dispose()

    def test_builder_engine_is_one_db_across_threads(self) -> None:
        engine = engine_factory.build_in_memory_sqlite_engine(":memory:")
        try:
            with engine.connect() as conn:
                conn.exec_driver_sql("CREATE TABLE t (v INTEGER)")
                conn.exec_driver_sql("INSERT INTO t VALUES (42)")
                conn.commit()

            def read_v() -> object:
                with engine.connect() as conn:
                    return conn.exec_driver_sql("SELECT v FROM t").scalar()

            assert _in_worker(read_v) == 42, "worker thread must see the same in-memory db"
        finally:
            engine.dispose()

    def test_an_invalidated_connection_comes_back_as_a_fresh_db(self) -> None:
        engine = engine_factory.build_in_memory_sqlite_engine(":memory:")
        try:
            with engine.connect() as conn:
                conn.exec_driver_sql("CREATE TABLE t (v INTEGER)")
                conn.commit()
                conn.invalidate()
            with engine.connect() as conn:
                assert conn.exec_driver_sql("SELECT count(*) FROM sqlite_master WHERE name = 't'").scalar() == 0
        finally:
            engine.dispose()


class TestInMemoryFactoryCoherence:
    """In-memory SQLite through the shared factory: one db per
    datasource name, coherent across threads, disposed cleanly on reset."""

    @staticmethod
    def _mem(name: str) -> DatasourceConfig:
        return DatasourceConfig(name=name, type="sqlite", database=":memory:")

    def test_cache_key_carries_the_datasource_name_for_memory(self) -> None:
        a, b = self._mem("iso_a"), self._mem("iso_b")
        key_a = engine_factory._cache_key(datasource=a, connection_string=a.get_connection_string())
        key_b = engine_factory._cache_key(datasource=b, connection_string=b.get_connection_string())
        assert key_a != key_b, "two :memory: datasources must not share a cache key"

    def test_cross_thread_coherence_through_the_factory(self) -> None:
        engine_factory.reset_cache()
        ds = self._mem("coh")
        engine = engine_factory.get_engine(ds)
        with engine.connect() as conn:
            conn.exec_driver_sql("CREATE TABLE t (v INTEGER)")
            conn.exec_driver_sql("INSERT INTO t VALUES (7)")
            conn.commit()

        def read_v() -> object:
            with engine_factory.get_engine(ds).connect() as conn:
                return conn.exec_driver_sql("SELECT v FROM t").scalar()

        assert _in_worker(read_v) == 7
        engine_factory.reset_cache()

    def test_per_datasource_isolation_in_the_factory(self) -> None:
        engine_factory.reset_cache()
        a, b = self._mem("iso_a"), self._mem("iso_b")
        with engine_factory.get_engine(a).connect() as conn:
            conn.exec_driver_sql("CREATE TABLE only_a (x INTEGER)")
            conn.commit()
        with engine_factory.get_engine(b).connect() as conn:
            tables = [
                r[0] for r in conn.exec_driver_sql(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            ]
        assert "only_a" not in tables, "distinct in-memory datasources must not share a db"
        engine_factory.reset_cache()

    def test_reset_closes_a_multithread_in_memory_engine_cleanly(self, caplog) -> None:
        engine_factory.reset_cache()
        ds = self._mem("multi")
        engine = engine_factory.get_engine(ds)
        with engine.connect() as conn:
            conn.exec_driver_sql("CREATE TABLE t (v INTEGER)")
            conn.commit()

        def read_all() -> object:
            with engine.connect() as conn:
                return conn.exec_driver_sql("SELECT * FROM t").fetchall()

        _in_worker(read_all)  # touch the engine from a second thread
        with caplog.at_level(logging.WARNING), warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            engine_factory.reset_cache()
        bad = [
            r.message for r in caplog.records
            if any(sig in r.message.lower() for sig in ("dispose", "close", "thread", "programmingerror"))
        ]
        assert not bad, bad
        if _ON_313:
            unclosed = [w for w in caught if "unclosed database" in str(w.message).lower()]
            assert not unclosed, [str(w.message) for w in unclosed]


@pytest.mark.skipif(not hasattr(os, "fork"), reason="POSIX fork")
@pytest.mark.filterwarnings("ignore:.*fork.*:DeprecationWarning")
def test_a_child_forked_while_the_cache_lock_is_held_can_build_engines(tmp_path) -> None:
    ds = DatasourceConfig(name="f", type="sqlite", database=_existing_db(tmp_path / "fork.db"))
    read_fd, write_fd = os.pipe()
    with engine_factory._cache_lock:
        pid = os.fork()
        if pid == 0:  # pragma: no cover - child
            try:
                os.close(read_fd)
                with engine_factory.get_engine(ds).connect() as conn:
                    conn.exec_driver_sql("SELECT 1")
                os.write(write_fd, b"ok")
            finally:
                os._exit(0)
    os.close(write_fd)
    try:
        ready, _, _ = select.select([read_fd], [], [], 15)
        if not ready:
            os.kill(pid, signal.SIGKILL)
        report = os.read(read_fd, 64) if ready else b"child deadlocked"
    finally:
        os.close(read_fd)
        os.waitpid(pid, 0)
        engine_factory.invalidate_engine(ds)
    assert report == b"ok"
