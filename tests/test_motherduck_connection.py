"""A ``motherduck`` datasource connects to the Postgres endpoint from typed fields, verified and bounded in time
(spec: database/execution)."""

from __future__ import annotations

import asyncio
import gc
import ssl
import stat
import sys
import tempfile
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from sqlalchemy.engine.url import make_url
from sqlalchemy.pool import QueuePool

from slayer.core import errors
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import AuthenticationRefused, DatabaseUnavailable
from slayer.sql import connection_policy
from slayer.sql.dialects import DuckdbDialect, dialect_for_ds_type
from slayer.sql.dialects.reflection import SchemaLocation
from slayer.sql.dialects.schema_names import location_of_legacy_token
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests import _motherduck_fake as fake
from tests._motherduck_fake import HOST, TOKEN, VERIFYING_URL, datasource
from tests._tier2_connect import connect_kwargs, datasource_kwargs, files_holding, make_pki

_PEM = make_pki(server_hosts=[HOST]).ca_pem
_URL_TOKEN = "url-token"


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    held = bool(engine_factory._engine_cache)
    engine_factory.reset_cache()
    if held:
        gc.collect()


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path))
    return SQLiteStorage(db_path=str(tmp_path / "slayer.db"))


@pytest.fixture
def temp_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The process's temporary directory, isolated for this test."""
    root = tmp_path / "tmp"
    root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(root))
    return root


def _trust_store(monkeypatch: pytest.MonkeyPatch, cafile: str | None) -> None:
    """Make the host's default CA file ``cafile``."""
    monkeypatch.setattr(ssl, "get_default_verify_paths", lambda: SimpleNamespace(cafile=cafile, capath=None))


def _raw(url: str = VERIFYING_URL, **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name="md_raw", type="motherduck", connection_string=url, **overrides)


def _refusal(ds: DatasourceConfig) -> errors.DatasourceFieldError:
    with pytest.raises(errors.DatasourceFieldError) as raised:
        ds.get_connection_string()
    return raised.value


def _assert_names(err: errors.DatasourceFieldError, *, ds: DatasourceConfig, fields: set[str]) -> None:
    assert (err.datasource_name, err.ds_type) == (ds.name, "motherduck")
    assert fields <= set(err.fields)
    message = str(err)
    assert ds.name in message
    assert all(f in message for f in fields)
    assert TOKEN not in message
    assert _URL_TOKEN not in message


# ---------------------------------------------------------------------------
# The URL is built from fields
# ---------------------------------------------------------------------------


def test_the_url_is_built_from_fields() -> None:
    raw = datasource(password="a/b@c").get_connection_string()
    url = make_url(raw)
    assert url.drivername == "postgresql+psycopg"
    assert (url.username, url.password) == ("postgres", "a/b@c")
    assert (url.host, url.port, url.database) == (HOST, 5432, "sales")
    assert "a/b@c" not in raw
    assert ":a%2Fb%40c@" in raw


def test_the_driver_receives_the_fields() -> None:
    kwargs = datasource_kwargs(datasource())
    assert (kwargs["host"], int(kwargs["port"]), kwargs["dbname"]) == (HOST, 5432, "sales")
    assert (kwargs["user"], kwargs["password"]) == ("postgres", TOKEN)


def test_a_url_naming_no_driver_uses_psycopg() -> None:
    bare = VERIFYING_URL.replace("postgresql+psycopg://", "postgresql://")
    assert make_url(_raw(bare).get_connection_string()).drivername == "postgresql+psycopg"


# ---------------------------------------------------------------------------
# Fields are checked when the datasource is saved and when it connects
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("field", ["region", "password", "database"])
def test_a_missing_required_field_is_refused(field: str) -> None:
    ds = datasource(**{field: None})
    _assert_names(_refusal(ds), ds=ds, fields={field})


@pytest.mark.parametrize("field", ["region", "password", "database"])
async def test_the_same_refusal_at_save_and_at_connect(
    storage: StorageBackend, monkeypatch: pytest.MonkeyPatch, field: str,
) -> None:
    def _refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a connection was attempted")

    monkeypatch.setattr(engine_factory, "_build_engine", _refuse)
    ds = datasource(**{field: None})
    with pytest.raises(errors.DatasourceFieldError) as at_save:
        await storage.save_datasource(ds)
    with pytest.raises(errors.DatasourceFieldError) as at_connect:
        engine_factory.get_engine(ds)
    _assert_names(at_save.value, ds=ds, fields={field})
    assert str(at_connect.value) == str(at_save.value)
    assert await storage.get_datasource(ds.name) is None


@pytest.mark.parametrize(
    ("field", "value"),
    [("tls", True), ("host", "pg.example"), ("port", 5432), ("username", "u"), ("warehouse", "wh")],
)
async def test_a_field_the_type_does_not_read_is_refused(storage: StorageBackend, field: str, value: Any) -> None:
    ds = datasource(**{field: value})
    _assert_names(_refusal(ds), ds=ds, fields={field})
    with pytest.raises(errors.DatasourceFieldError):
        await storage.save_datasource(ds)


async def test_a_complete_datasource_saves(storage: StorageBackend) -> None:
    ds = datasource(schema_name="shop", connect_timeout=5)
    await storage.save_datasource(ds)
    assert await storage.get_datasource(ds.name) == ds


# ---------------------------------------------------------------------------
# A connection_string replaces region, password and database only
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("driver", ["asyncpg", "psycopg2", "pg8000"])
async def test_another_driver_is_refused_at_save_and_at_connect(storage: StorageBackend, driver: str) -> None:
    ds = _raw(VERIFYING_URL.replace("+psycopg://", f"+{driver}://"))
    with pytest.raises(errors.SlayerError) as at_save:
        await storage.save_datasource(ds)
    with pytest.raises(errors.SlayerError) as at_connect:
        engine_factory.get_engine(ds)
    for raised in (at_save, at_connect):
        assert ds.name in str(raised.value)
        assert _URL_TOKEN not in str(raised.value)
    assert await storage.get_datasource(ds.name) is None


@pytest.mark.parametrize(
    "query", ["", "?sslmode=require", "?sslmode=verify-ca", "?sslmode=prefer", "?sslmode=disable"],
    ids=["no-sslmode", "require", "verify-ca", "prefer", "disable"],
)
def test_a_url_that_does_not_verify_is_refused(query: str) -> None:
    ds = _raw(VERIFYING_URL.partition("?")[0] + query)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    _assert_names(raised.value, ds=ds, fields={"tls", "ca_certificate"})


async def test_a_url_that_does_not_verify_is_refused_at_save(storage: StorageBackend) -> None:
    ds = _raw(VERIFYING_URL.partition("?")[0] + "?sslmode=require")
    with pytest.raises(errors.DatasourceFieldError) as raised:
        await storage.save_datasource(ds)
    _assert_names(raised.value, ds=ds, fields={"tls", "ca_certificate"})


async def test_a_url_that_verifies_is_accepted(storage: StorageBackend) -> None:
    ds = _raw()
    await storage.save_datasource(ds)
    kwargs = datasource_kwargs(ds)
    assert kwargs["sslmode"] == "verify-full"
    assert (kwargs["host"], kwargs["dbname"], kwargs["password"]) == (HOST, "sales", _URL_TOKEN)


def test_a_url_skips_the_field_requirements() -> None:
    assert _raw().get_connection_string() == VERIFYING_URL


def test_a_url_still_takes_the_ca_and_the_limit(temp_root: Path) -> None:
    kwargs = datasource_kwargs(_raw(ca_certificate=_PEM, connect_timeout=5))
    assert kwargs["sslmode"] == "verify-full"
    assert _PEM in Path(kwargs["sslrootcert"]).read_text()
    assert float(kwargs["connect_timeout"]) == 5


def test_a_url_still_takes_the_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    client = SlayerSQLClient(_raw(schema_name="shop"))
    client.execute_sync("SELECT 1 AS x")
    assert _uses(server) == ["sales.shop"]


# ---------------------------------------------------------------------------
# The schema is each connection's current schema
# ---------------------------------------------------------------------------


def _uses(server: fake.FakeServer) -> list[str]:
    """The target of each ``USE`` statement sent, unquoted."""
    return [
        s.sql.split(None, 1)[1].replace('"', "").rstrip(";")
        for s in server.sent if s.sql.strip().upper().startswith("USE ")
    ]


def test_the_schema_is_set_once_when_the_connection_opens(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    client = SlayerSQLClient(datasource(schema_name="shop"))
    client.execute_sync("SELECT 1 AS x")
    client.execute_sync("SELECT 2 AS x")
    assert len(server.connections) == 1
    assert _uses(server) == ["sales.shop"]
    assert server.sent.index(server.of("SELECT 1 AS x")[0]) > [s.sql.upper()[:4] for s in server.sent].index("USE ")


def test_the_schema_is_set_before_the_driver_reads_the_default_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    SlayerSQLClient(datasource(schema_name="shop")).execute_sync("SELECT 1 AS x")
    sent = [s.sql.strip().lower() for s in server.sent]
    assert sent.index('use "sales"."shop"') < sent.index("select current_schema()")


@pytest.mark.parametrize(("schema_name", "use"), [
    ('"q.4"', 'USE "sales"."q.4"'),
    ("other.shop", 'USE "other"."shop"'),
])
def test_the_schema_name_is_read_by_the_schema_spelling_rule(
    monkeypatch: pytest.MonkeyPatch, schema_name: str, use: str,
) -> None:
    server = fake.install(monkeypatch)
    SlayerSQLClient(datasource(schema_name=schema_name)).execute_sync("SELECT 1 AS x")
    assert [s.sql.strip() for s in server.sent if s.sql.strip().upper().startswith("USE ")] == [use]


async def test_each_schema_is_listed_once_with_its_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """The endpoint lists ``main`` in every database the token sees."""
    server = fake.install(monkeypatch)
    server.answers("duckdb_schemas", columns=[("database_name", 25), ("schema_name", 25)],
                   rows=[("sales", "main"), ("sales", "shop"), ("system", "main")])
    client = SlayerSQLClient(datasource())
    assert await client.list_schema_locations() == [
        SchemaLocation(name="main", catalog="sales"), SchemaLocation(name="shop", catalog="sales"),
        SchemaLocation(name="main", catalog="system"),
    ]
    with pytest.warns(FutureWarning):
        tokens = await client.list_schemas()
    assert tokens == ["sales.main", "sales.shop", "system.main"]


def test_a_malformed_region_is_refused() -> None:
    ds = datasource(region="eu-central-1.example.com/x")
    _assert_names(_refusal(ds), ds=ds, fields={"region"})


def test_a_replacement_connection_sets_its_schema_again(monkeypatch: pytest.MonkeyPatch) -> None:
    server = fake.install(monkeypatch)
    ds = datasource(schema_name="shop")
    client = SlayerSQLClient(ds)
    client.execute_sync("SELECT 1 AS x")
    engine_factory.get_engine(ds).dispose()
    client.execute_sync("SELECT 2 AS x")
    assert len(server.connections) == 2
    assert _uses(server) == ["sales.shop", "sales.shop"]


def test_no_native_hstore_lookup() -> None:
    engine: Any = engine_factory.get_engine(datasource())
    assert engine.dialect._has_native_hstore is False


# ---------------------------------------------------------------------------
# TLS always verifies the server
# ---------------------------------------------------------------------------


def test_the_driver_verifies_against_the_trust_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cafile = tmp_path / "cert.pem"
    cafile.write_text(_PEM)
    _trust_store(monkeypatch, str(cafile))
    kwargs = datasource_kwargs(datasource())
    assert kwargs["sslmode"] == "verify-full"
    assert kwargs["sslrootcert"] == str(cafile)


def test_a_private_ca_replaces_the_trust_store(temp_root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _trust_store(monkeypatch, None)
    kwargs = datasource_kwargs(datasource(ca_certificate=_PEM))
    assert kwargs["sslmode"] == "verify-full"
    file = Path(kwargs["sslrootcert"])
    assert file.read_text().strip() == _PEM.strip()
    assert stat.S_IMODE(file.stat().st_mode) == 0o600


@pytest.mark.parametrize("form", ["fields", "url"])
def test_a_host_without_a_trust_store_is_refused(monkeypatch: pytest.MonkeyPatch, form: str) -> None:
    _trust_store(monkeypatch, None)
    ds = datasource() if form == "fields" else _raw()
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    _assert_names(raised.value, ds=ds, fields={"ca_certificate"})


def test_no_setting_turns_verification_off() -> None:
    for attempt in ({"tls": False}, {"tls": True}):
        ds = datasource(**attempt)
        with pytest.raises(errors.DatasourceFieldError):
            ds.get_connection_string()


def test_a_disposed_engine_still_verifies(temp_root: Path) -> None:
    engine = engine_factory.get_engine(datasource(ca_certificate=_PEM))
    before = connect_kwargs(engine)["sslrootcert"]
    engine.dispose()
    after = connect_kwargs(engine)["sslrootcert"]
    assert after == before
    assert _PEM in Path(after).read_text()


def test_the_ca_file_is_removed_when_its_engine_is_released(temp_root: Path) -> None:
    engine = engine_factory.get_engine(datasource(ca_certificate=_PEM))
    assert len(files_holding(temp_root, _PEM)) == 1
    engine_factory.reset_cache()
    del engine
    gc.collect()
    assert files_holding(temp_root, _PEM) == []


def test_a_ca_file_shared_by_two_engines_outlives_the_first(temp_root: Path) -> None:
    first = engine_factory.get_engine(datasource("a", ca_certificate=_PEM))
    second = engine_factory.get_engine(datasource("b", ca_certificate=_PEM, connect_timeout=7))
    assert first is not second
    assert connect_kwargs(first)["sslrootcert"] == connect_kwargs(second)["sslrootcert"]
    engine_factory.reset_cache()
    del first
    gc.collect()
    assert Path(connect_kwargs(second)["sslrootcert"]).exists()
    del second
    gc.collect()
    assert files_holding(temp_root, _PEM) == []


# ---------------------------------------------------------------------------
# Connecting is bounded in time
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("form", ["fields", "url"])
@pytest.mark.parametrize(("connect_timeout", "expected"), [(None, 30), (5, 5), (2.5, 3), (0.5, 2)])
def test_the_driver_receives_the_connect_limit(form: str, connect_timeout: float | None, expected: int) -> None:
    ds = datasource(connect_timeout=connect_timeout) if form == "fields" else _raw(connect_timeout=connect_timeout)
    assert float(datasource_kwargs(ds)["connect_timeout"]) == expected


@pytest.mark.parametrize("form", ["fields", "url"])
def test_a_server_that_does_not_answer_fails_naming_the_limit(monkeypatch: pytest.MonkeyPatch, form: str) -> None:
    server = fake.install(monkeypatch)
    server.connect_error = psycopg.OperationalError("connection timeout expired")
    ds = datasource("md_silent", connect_timeout=5) if form == "fields" else _raw(connect_timeout=5)
    engine = engine_factory.get_engine(ds)
    with pytest.raises(DatabaseUnavailable) as raised:
        engine.connect()
    message = str(raised.value)
    assert ds.name in message
    assert "5 seconds" in message
    assert "connect_timeout" in message
    assert raised.value.connect_limit == 5
    assert TOKEN not in message
    assert _URL_TOKEN not in message


@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")])
def test_a_non_positive_limit_is_refused(value: float) -> None:
    ds = datasource(connect_timeout=value)
    _assert_names(_refusal(ds), ds=ds, fields={"connect_timeout"})


@pytest.mark.parametrize(
    "change", [{"schema_name": "shop"}, {"connect_timeout": 7}, {"ca_certificate": _PEM}, {"password": "other-token"}],
    ids=["schema_name", "connect_timeout", "ca_certificate", "password"],
)
def test_a_changed_setting_builds_a_new_engine(temp_root: Path, change: dict[str, Any]) -> None:
    before = engine_factory.get_engine(datasource())
    assert engine_factory.get_engine(datasource()) is before
    assert engine_factory.get_engine(datasource(**change)) is not before


# ---------------------------------------------------------------------------
# A wrong token fails cleanly
# ---------------------------------------------------------------------------

_NOT_A_TOKEN = 'connection failed: connection to server at "3.72.0.1", port 5432 failed: FATAL:  invalid username/password'
_REFUSED_TOKEN = (
    "connection failed: FATAL:  could not connect to database: Your request is not authenticated. "
    "Please check your MotherDuck token."
)
_MISSING_DATABASE = 'connection failed: FATAL:  could not connect to database: no database/share named "nope" found'


@pytest.mark.parametrize("text", [_NOT_A_TOKEN, _REFUSED_TOKEN], ids=["not-a-token", "refused-token"])
def test_the_servers_token_refusals_are_credential_rejections(text: str) -> None:
    assert dialect_for_ds_type("motherduck").credentials_rejected(psycopg.OperationalError(text)) is True


def test_a_missing_database_is_not_a_credential_rejection() -> None:
    assert dialect_for_ds_type("motherduck").credentials_rejected(psycopg.OperationalError(_MISSING_DATABASE)) is False


def _sync(client: SlayerSQLClient) -> Any:
    return client.execute_sync("SELECT 1 AS x")


def _async(client: SlayerSQLClient) -> Any:
    return asyncio.run(client.execute("SELECT 1 AS x"))


@pytest.mark.parametrize("run", [_sync, _async], ids=["sync", "async"])
@pytest.mark.parametrize("text", [_NOT_A_TOKEN, _REFUSED_TOKEN], ids=["not-a-token", "refused-token"])
def test_a_wrong_token_fails_cleanly(
    monkeypatch: pytest.MonkeyPatch, run: Callable[[SlayerSQLClient], Any], text: str,
) -> None:
    server = fake.install(monkeypatch)
    server.connect_error = psycopg.OperationalError(text)
    ds = datasource("md_wrong")
    engine = engine_factory.get_engine(ds)
    client = SlayerSQLClient(ds)
    with pytest.raises(AuthenticationRefused) as raised:
        run(client)
    assert "md_wrong" in str(raised.value)
    assert TOKEN not in str(raised.value)
    assert len(server.connects) == 1
    assert isinstance(engine.pool, QueuePool)
    assert engine.pool.checkedout() == 0


# ---------------------------------------------------------------------------
# A missing driver names the postgres extra
# ---------------------------------------------------------------------------


def test_a_missing_driver_names_the_postgres_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "psycopg", None)
    ds = datasource()
    client = SlayerSQLClient(ds)
    with pytest.raises(errors.MissingDriverError) as raised:
        client.execute_sync("SELECT 1")
    assert (raised.value.datasource_name, raised.value.ds_type, raised.value.missing) == (ds.name, "motherduck", "psycopg")
    assert "pip install 'motley-slayer[postgres]'" in str(raised.value)


# ---------------------------------------------------------------------------
# Callers that choose a dialect by SQLAlchemy backend name
# ---------------------------------------------------------------------------


def test_its_database_is_never_a_local_one() -> None:
    ds = datasource(database=":memory:")
    assert engine_factory.local_database(ds.get_connection_string()).kind == "remote"
    assert SlayerSQLClient(ds)._in_memory() is False
    assert engine_factory.holds_local_file(engine_factory.get_engine(ds)) is False


def test_its_schema_tokens_are_catalog_qualified() -> None:
    """As on DuckDB: ``sales.shop`` is schema ``shop`` of database ``sales``."""
    assert dialect_for_ds_type("motherduck").catalog_qualified_schema_tokens is True
    ref = location_of_legacy_token("sales.shop", dialect=dialect_for_ds_type("motherduck"))
    assert (ref.catalog, ref.name) == ("sales", "shop")


def test_transaction_pooler_is_refused() -> None:
    ds = datasource(transaction_pooler=True)
    with pytest.raises(ValueError, match="transaction_pooler applies only to postgres"):
        engine_factory.get_engine(ds)


def test_its_engines_are_synchronous() -> None:
    assert dialect_for_ds_type("motherduck").builds_sync_engines is True
    assert SlayerSQLClient(datasource())._async_url() is None


# ---------------------------------------------------------------------------
# A duckdb datasource naming a MotherDuck database is unchanged
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["md:sales", "motherduck:sales"])
def test_a_duckdb_datasource_naming_a_motherduck_database_is_unchanged(name: str) -> None:
    ds = DatasourceConfig(name="duck", type="duckdb", database=name)
    url = ds.get_connection_string()
    assert url == f"duckdb:///{name}"
    dialect = dialect_for_ds_type("duckdb")
    assert type(dialect) is DuckdbDialect
    assert engine_factory.local_database(url).kind == "remote"
    kwargs = connection_policy.engine_kwargs(url=url, dialect=dialect, datasource=ds)
    kwargs.pop("slayer_dialect")
    assert kwargs == {"plugins": ["slayer_connection_policy"]}
    assert dialect.build_engine(ds, connection_string=url) is None
    assert dialect.connect_limit(ds) is None
