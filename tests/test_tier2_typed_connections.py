"""Databricks, Oracle, Athena, Presto and Spark connect from typed fields, bounded in time (spec: database/execution)."""

from __future__ import annotations

import asyncio
import contextlib
import socket
import sqlite3
import ssl
import sys
import time
from collections.abc import Callable, Generator, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
import sqlalchemy as sa
from sqlalchemy.engine.url import make_url
from sqlalchemy.exc import OperationalError
from sqlalchemy.pool import NullPool

from slayer.core import errors, probes
from slayer.core.models import DatasourceConfig
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery
from slayer.database import client as client_module
from slayer.database import engine_factory
from slayer.database import errors as sql_errors
from slayer.database.client import ExecutionResult, SlayerSQLClient
from slayer.database.errors import AuthenticationRefused, DatabaseUnavailable
from slayer.sql import connection_policy
from slayer.sql.dialects import dialect_for_ds_type
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import _engine_generate, disposable_engine
from tests._field_builders import public_orders
from tests._tier2_connect import DBX_HOST, DBX_PATH, FIELDS, RAW_URLS, datasource_kwargs

@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


def _ds(ds_type: str, **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=f"{ds_type}_ds", **{**FIELDS[ds_type], **overrides})


def _limits(ds_type: str, kwargs: dict[str, Any]) -> list[float]:
    """Each connect-limit setting ``ds_type``'s driver received."""
    if ds_type == "databricks":
        return [kwargs["_socket_timeout"], kwargs["_retry_stop_after_attempts_duration"]]
    if ds_type == "oracle":
        return [kwargs["tcp_connect_timeout"]]
    if ds_type == "athena":
        return [kwargs["config"].connect_timeout, kwargs["config"].read_timeout]
    if ds_type == "presto":
        return [kwargs["requests_kwargs"]["timeout"]]
    if ds_type == "motherduck":
        return [kwargs["connect_timeout"]]
    return [kwargs["timeout"]]


# ---------------------------------------------------------------------------
# URLs built from typed fields
# ---------------------------------------------------------------------------


def test_databricks_connects_with_a_token() -> None:
    url = make_url(_ds("databricks", password="dapi/t@ken").get_connection_string())
    assert url.drivername == "databricks"
    assert (url.username, url.password, url.host) == ("token", "dapi/t@ken", DBX_HOST)
    assert dict(url.query) == {"http_path": DBX_PATH, "catalog": "main", "schema": "sales"}


@pytest.mark.parametrize(
    ("identity", "database", "query"),
    [({"service_name": "s"}, ("", None), {"service_name": "s"}), ({"service_name": None, "sid": "X"}, ("X",), {})],
    ids=["service_name", "sid"],
)
def test_oracle_connects_by_service_name_or_sid(identity: dict[str, Any], database: tuple, query: dict) -> None:
    url = make_url(_ds("oracle", **identity).get_connection_string())
    assert url.drivername == "oracle+oracledb"
    assert (url.host, url.port, url.username, url.password) == ("ora.example", 1521, "u", "p")
    assert url.database in database
    assert dict(url.query) == query


def test_athena_connects_with_a_key_pair() -> None:
    url = make_url(_ds("athena", workgroup="wg", catalog="awsdatacatalog").get_connection_string())
    assert url.drivername == "awsathena+rest"
    assert (url.username, url.password) == ("AKIAKEY", "aws/secret+key")
    assert (url.host, url.port, url.database) == ("athena.eu-west-1.amazonaws.com", 443, "sales")
    assert dict(url.query) == {"s3_staging_dir": "s3://results/", "work_group": "wg", "catalog_name": "awsdatacatalog"}


def test_presto_connects_with_a_catalog_and_schema() -> None:
    assert _ds("presto").get_connection_string() == "presto://u@presto.example:8080/hive/default"


def test_spark_connects_over_the_binary_transport() -> None:
    ds = _ds("spark")
    assert ds.get_connection_string() == "impala://u@spark.example:10000/default"
    kwargs = datasource_kwargs(ds)
    assert kwargs["auth_mechanism"] == "PLAIN"
    assert not kwargs.get("use_http_transport")


def test_spark_connects_over_the_http_transport() -> None:
    kwargs = datasource_kwargs(_ds("spark", transport="http", http_path="cliservice"))
    assert kwargs["use_http_transport"] is True
    assert kwargs["http_path"] == "cliservice"


@pytest.mark.parametrize(("transport", "port"), [(None, 10000), ("binary", 10000), ("http", 10001)])
def test_spark_defaults_the_port_of_its_transport(transport: str | None, port: int) -> None:
    ds = _ds("spark", port=None, transport=transport, http_path="cliservice" if transport == "http" else None)
    assert make_url(ds.get_connection_string()).port == port


@pytest.mark.parametrize(("mechanism", "expected"), [("nosasl", "NOSASL"), ("plain", "PLAIN"), ("ldap", "LDAP")])
def test_spark_passes_its_auth_mechanism(mechanism: str, expected: str) -> None:
    kwargs = datasource_kwargs(_ds("spark", auth_mechanism=mechanism, username="u", password="p"))
    assert kwargs["auth_mechanism"] == expected
    assert (kwargs["user"], kwargs["password"]) == ("u", "p")


def test_credentials_are_percent_encoded() -> None:
    raw = _ds("oracle", username="a@b", password="p@ss/w:rd?#").get_connection_string()
    url = make_url(raw)
    assert url.drivername == "oracle+oracledb"
    assert (url.username, url.password, url.host) == ("a@b", "p@ss/w:rd?#", "ora.example")
    assert "p@ss/w:rd?#" not in raw


@pytest.mark.parametrize(
    ("ds_type", "raw", "pinned"),
    [
        ("oracle", "oracle://u:p@h:1521/?service_name=s", "oracle+oracledb://u:p@h:1521/?service_name=s"),
        (
            "athena",
            "awsathena://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F",
            "awsathena+rest://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F",
        ),
    ],
    ids=["oracle", "athena"],
)
def test_bare_oracle_and_athena_urls_use_their_default_driver(ds_type: str, raw: str, pinned: str) -> None:
    assert DatasourceConfig(name="d", type=ds_type, connection_string=raw).get_connection_string() == pinned


def _fields_of(ds_type: str) -> dict[str, Any]:
    return {k: v for k, v in FIELDS[ds_type].items() if k != "type"}


async def test_athena_generates_prestos_sql() -> None:
    dataset = public_orders()
    query = SlayerQuery(
        population=dataset.name,
        metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.revenue)")],
        dimensions=[QueryDimension(field="orders.status")],
    )
    presto = await _engine_generate(query=query, dataset=dataset, dialect="presto", datasource_fields=_fields_of("presto"))
    athena = await _engine_generate(query=query, dataset=dataset, dialect="athena", datasource_fields=_fields_of("athena"))
    assert athena == presto


# ---------------------------------------------------------------------------
# Connecting is bounded in time
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("ds_type", sorted(FIELDS))
@pytest.mark.parametrize(("connect_timeout", "expected"), [(None, 30), (5, 5)])
def test_each_driver_receives_the_limit(ds_type: str, connect_timeout: int | None, expected: int) -> None:
    kwargs = datasource_kwargs(_ds(ds_type, connect_timeout=connect_timeout))
    assert _limits(ds_type, kwargs) == [expected] * len(_limits(ds_type, kwargs))


@pytest.mark.parametrize("ds_type", sorted(RAW_URLS))
@pytest.mark.parametrize(("connect_timeout", "expected"), [(None, 30), (5, 5)])
def test_a_raw_url_gets_the_limit(ds_type: str, connect_timeout: int | None, expected: int) -> None:
    ds = DatasourceConfig(name="raw", type=ds_type, connection_string=RAW_URLS[ds_type], connect_timeout=connect_timeout)
    kwargs = datasource_kwargs(ds)
    assert _limits(ds_type, kwargs) == [expected] * len(_limits(ds_type, kwargs))


def test_athena_caps_its_retries() -> None:
    retries = datasource_kwargs(_ds("athena"))["config"].retries
    assert retries
    assert {"max_attempts", "total_max_attempts"} & set(retries)


@pytest.mark.parametrize("value", [0, -1, float("inf"), float("nan")])
@pytest.mark.parametrize("ds_type", ["oracle", "presto"])
def test_a_non_positive_limit_is_refused(ds_type: str, value: int) -> None:
    ds = _ds(ds_type, connect_timeout=value)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        ds.get_connection_string()
    assert "connect_timeout" in raised.value.fields


@pytest.fixture
def silent_server() -> Iterator[int]:
    """A port that accepts connections and never answers."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(8)
        yield listener.getsockname()[1]


def test_a_silent_spark_http_server_fails_within_the_limit(silent_server: int) -> None:
    ds = _ds("spark", host="127.0.0.1", port=silent_server, transport="http", http_path="cliservice", connect_timeout=2)
    client = SlayerSQLClient(ds)
    started = time.monotonic()
    try:
        with pytest.raises(DatabaseUnavailable) as raised:
            client.execute_sync("SELECT 1")
    finally:
        client.close()
    assert time.monotonic() - started < 5
    assert "connect_timeout" in str(raised.value)


@pytest.fixture
def unanswering_port() -> Iterator[int]:
    """A local port whose accept queue is full: a connection attempt gets no answer (Linux drops it)."""
    if not sys.platform.startswith("linux"):
        pytest.skip("only Linux drops a connection attempt to a full accept queue")
    with contextlib.ExitStack() as stack:
        listener = stack.enter_context(socket.socket())
        listener.bind(("127.0.0.1", 0))
        listener.listen(0)
        for _ in range(4):
            filler = stack.enter_context(socket.socket())
            filler.setblocking(False)
            filler.connect_ex(listener.getsockname())
        yield listener.getsockname()[1]


def test_a_silent_oracle_host_fails_within_the_limit(unanswering_port: int) -> None:
    ds = _ds("oracle", host="127.0.0.1", port=unanswering_port, connect_timeout=3)
    client = SlayerSQLClient(ds)
    started = time.monotonic()
    try:
        with pytest.raises(DatabaseUnavailable) as raised:
            client.execute_sync("SELECT 1 FROM dual")
    finally:
        client.close()
    assert 2.5 <= time.monotonic() - started < 10
    message = str(raised.value)
    assert ds.name in message
    assert "connect_timeout" in message
    assert "3" in message


# ---------------------------------------------------------------------------
# Databricks signs in with a token or as a service principal
# ---------------------------------------------------------------------------


def test_a_token_signs_in_directly() -> None:
    kwargs = datasource_kwargs(_ds("databricks"))
    assert kwargs["access_token"] == "dapi-token"
    assert "credentials_provider" not in kwargs


def _mock_sdk(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, MagicMock]:
    sdk_core = pytest.importorskip("databricks.sdk.core")
    config, oauth = MagicMock(name="Config"), MagicMock(name="oauth_service_principal")
    monkeypatch.setattr(sdk_core, "Config", config)
    monkeypatch.setattr(sdk_core, "oauth_service_principal", oauth)
    return config, oauth


def test_a_service_principal_signs_in_through_oauth(monkeypatch: pytest.MonkeyPatch) -> None:
    config, oauth = _mock_sdk(monkeypatch)
    provider_result = oauth.return_value = object()
    ds = _ds("databricks", password=None, client_id="sp-id", client_secret="sp-secret")
    assert make_url(ds.get_connection_string()).password is None
    assert "sp-secret" not in ds.get_connection_string()
    kwargs = datasource_kwargs(ds)
    assert not kwargs.get("access_token")
    assert kwargs["credentials_provider"]() is provider_result
    config.assert_called_once_with(
        host=f"https://{DBX_HOST}", client_id="sp-id", client_secret="sp-secret", auth_type="oauth-m2m",
    )
    oauth.assert_called_once_with(config.return_value)


def test_a_service_principal_signs_in_on_the_datasource_port(monkeypatch: pytest.MonkeyPatch) -> None:
    config, _ = _mock_sdk(monkeypatch)
    ds = _ds("databricks", password=None, client_id="sp-id", client_secret="sp-secret", port=8443)
    datasource_kwargs(ds)["credentials_provider"]()
    assert config.call_args.kwargs["host"] == f"https://{DBX_HOST}:8443"


def test_an_ambient_databricks_token_does_not_break_a_service_principal(monkeypatch: pytest.MonkeyPatch) -> None:
    sdk_core = pytest.importorskip("databricks.sdk.core")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi-ambient")
    oauth = MagicMock(name="oauth_service_principal")
    monkeypatch.setattr(sdk_core, "oauth_service_principal", oauth)
    for offline in ("_resolve_host_metadata", "init_auth"):
        monkeypatch.setattr(sdk_core.Config, offline, lambda _self: None)
    ds = _ds("databricks", password=None, client_id="sp-id", client_secret="sp-secret")
    datasource_kwargs(ds)["credentials_provider"]()
    (config,) = oauth.call_args.args
    assert (config.client_id, config.auth_type) == ("sp-id", "oauth-m2m")


def test_a_raw_url_ignores_a_stored_service_principal() -> None:
    ds = DatasourceConfig(
        name="raw", type="databricks", connection_string=f"databricks://other.example?http_path={DBX_PATH}",
        client_id="sp-id", client_secret="sp-secret",
    )
    assert "credentials_provider" not in datasource_kwargs(ds)


# ---------------------------------------------------------------------------
# An Athena datasource never uses the server's AWS identity
# ---------------------------------------------------------------------------


@pytest.fixture
def server_aws_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIASERVER")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "server-secret")
    monkeypatch.setenv("AWS_PROFILE", "server-profile")


@pytest.fixture
def no_aws_request(monkeypatch: pytest.MonkeyPatch) -> None:
    def _refuse(*_a: Any, **_k: Any) -> Any:
        raise AssertionError("a request was sent to AWS")

    monkeypatch.setattr("botocore.endpoint.Endpoint.make_request", _refuse)
    monkeypatch.setattr("pyathena.connect", _refuse)


@pytest.mark.usefixtures("server_aws_identity", "no_aws_request")
async def test_an_athena_datasource_without_keys_is_refused(tmp_path) -> None:
    ds = _ds("athena", username=None, password=None)
    storage = YAMLStorage(base_dir=str(tmp_path))
    with pytest.raises(errors.DatasourceFieldError) as at_save:
        await storage.save_datasource(ds)
    with pytest.raises(errors.DatasourceFieldError) as at_connect:
        engine_factory.get_engine(ds)
    for raised in (at_save, at_connect):
        assert {"username", "password"} <= set(raised.value.fields)


@pytest.mark.usefixtures("server_aws_identity", "no_aws_request")
@pytest.mark.parametrize(
    "url",
    [
        "awsathena+rest://@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F",
        "awsathena+rest://K@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F",
    ],
    ids=["no-keys", "no-secret"],
)
def test_an_athena_url_without_keys_is_refused(url: str) -> None:
    ds = DatasourceConfig(name="athena_raw", type="athena", connection_string=url)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    assert (raised.value.datasource_name, raised.value.ds_type) == ("athena_raw", "athena")
    assert {"username", "password"} <= set(raised.value.fields)
    assert "athena_raw" in str(raised.value)


@pytest.mark.usefixtures("server_aws_identity", "no_aws_request")
@pytest.mark.parametrize("parameter", ["profile_name", "role_arn"])
def test_an_athena_url_naming_a_profile_or_a_role_is_refused(parameter: str) -> None:
    url = f"{RAW_URLS['athena']}&{parameter}=x"
    ds = DatasourceConfig(name="athena_raw", type="athena", connection_string=url)
    with pytest.raises(errors.DatasourceFieldError) as raised:
        engine_factory.get_engine(ds)
    assert (raised.value.datasource_name, raised.value.ds_type) == ("athena_raw", "athena")
    assert parameter in str(raised.value)


@pytest.mark.usefixtures("server_aws_identity")
def test_the_keys_given_are_the_keys_used() -> None:
    kwargs = datasource_kwargs(_ds("athena"))
    assert kwargs["aws_access_key_id"] == "AKIAKEY"
    assert kwargs["aws_secret_access_key"] == "aws/secret+key"
    assert kwargs["region_name"] == "eu-west-1"
    assert "profile_name" not in kwargs


# ---------------------------------------------------------------------------
# A driver's own transport failures reach the client typed
# ---------------------------------------------------------------------------


def _failing_impyla(monkeypatch: pytest.MonkeyPatch, exc: Exception) -> list[int]:
    """Make every impyla connection attempt raise ``exc``; returns the log of attempts."""
    impala_dbapi = pytest.importorskip("impala.dbapi")
    attempts: list[int] = []

    def _connect(*_a: Any, **_k: Any) -> Any:
        attempts.append(1)
        raise exc

    monkeypatch.setattr(impala_dbapi, "connect", _connect)
    return attempts


def _execute_fails(ds: DatasourceConfig, expected: type[Exception]) -> str:
    client = SlayerSQLClient(ds)
    try:
        with pytest.raises(expected) as raised:
            client.execute_sync("SELECT 1")
    finally:
        client.close()
    return str(raised.value)


def test_a_transport_failure_names_its_cause(monkeypatch: pytest.MonkeyPatch) -> None:
    transport = pytest.importorskip("thrift.transport.TTransport")
    cause = ssl.SSLCertVerificationError("certificate verify failed: Hostname mismatch")
    _failing_impyla(monkeypatch, transport.TTransportException(message="Could not connect to any of [h]", inner=cause))
    message = _execute_fails(_ds("spark", tls=True), DatabaseUnavailable)
    assert "spark_ds" in message
    assert "certificate verify failed" in message


def test_a_thrift_connect_timeout_is_no_answer(monkeypatch: pytest.MonkeyPatch) -> None:
    transport = pytest.importorskip("thrift.transport.TTransport")
    # TSocket keeps the socket error in ``inner`` only, with no ``__cause__``.
    failure = transport.TTransportException(message="Could not connect to any of [h]", inner=TimeoutError("timed out"))
    attempts = _failing_impyla(monkeypatch, failure)
    client = SlayerSQLClient(_ds("spark"))
    try:
        with pytest.raises(DatabaseUnavailable) as raised:
            client.execute_sync("SELECT 1")
    finally:
        client.close()
    assert raised.value.reason is sql_errors.ConnectFailure.NO_ANSWER
    assert len(attempts) == 1


def test_a_refused_spark_login_is_an_authentication_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    transport = pytest.importorskip("thrift.transport.TTransport")
    _failing_impyla(monkeypatch, transport.TTransportException(message="Bad status: 3 (b'Error validating the login')"))
    message = _execute_fails(_ds("spark", auth_mechanism="ldap", username="u", password="wrong"), AuthenticationRefused)
    assert "spark_ds" in message


# ---------------------------------------------------------------------------
# A pooled connection the server dropped
# ---------------------------------------------------------------------------


def test_a_pooled_connection_the_server_dropped_is_replaced(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Oracle's policy and listener over SQLite: no type that bounds connecting runs in-process.
    dialect = dialect_for_ds_type("oracle")
    with disposable_engine(f"sqlite:///{tmp_path / 'pooled.db'}") as engine:
        connection_policy._install(engine, dialect=dialect)
        engine_factory._attach_connect_failure_listener(engine=engine, datasource=_ds("oracle"), dialect=dialect)
        with engine.connect() as conn:
            dropped = conn.connection.dbapi_connection
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1

        real = time.monotonic
        idle = connection_policy.IDLE_PING_SECONDS + 1
        monkeypatch.setattr("slayer.sql.connection_policy.monotonic", lambda: real() + idle)
        pinged: list[Any] = []

        def _ping_fails(dbapi_connection: Any) -> bool:
            pinged.append(dbapi_connection)
            raise sqlite3.OperationalError("server closed the connection")

        monkeypatch.setattr(engine.dialect, "do_ping", _ping_fails)
        with engine.connect() as conn:
            assert conn.connection.dbapi_connection is not dropped
            assert conn.exec_driver_sql("SELECT 1").scalar() == 1
        assert pinged == [dropped]


# ---------------------------------------------------------------------------
# A transient connect failure is retried within the connect limit
# ---------------------------------------------------------------------------

# Stub ``_execute_sql_sync`` never touches the engine.
_NO_ENGINE: Any = object()
_LOOPS = ["sync", "threaded"]


def _refused() -> Exception:
    return sqlite3.OperationalError("the listener said no")


def _silent() -> Exception:
    return TimeoutError("timed out")


def _rejected() -> Exception:
    return sqlite3.OperationalError("ORA-01017: invalid username or password")


class _Clock:
    """A clock only the tests move: a wait advances it and is logged."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    async def asleep(self, seconds: float) -> None:
        self.sleep(seconds)


class _LateClock(_Clock):
    """A clock whose every wait lasts ``late`` seconds longer than asked."""

    def __init__(self, late: float) -> None:
        super().__init__()
        self.late = late

    def sleep(self, seconds: float) -> None:
        super().sleep(seconds)
        self.now += self.late


class _ProbeListener:
    def on_start(self, probe: probes.Probe) -> None:
        pass

    def on_end(self, probe: probes.Probe, *, error: BaseException | None) -> None:
        pass


@contextlib.contextmanager
def _retry_probe() -> Generator[probes.Probe]:
    """An open probe, as a statement runs under; its events outlive the block."""
    listener = _ProbeListener()
    probes.add_listener(listener)
    try:
        with probes.scope(name="db.execute") as opened:
            yield opened
    finally:
        probes.remove_listener(listener)


def _retries(probe: probes.Probe) -> int:
    return len([event for event in probe.events if event.name == "db.retry"])


async def _inline(func: Callable[..., Any], **kwargs: Any) -> Any:
    return func(**kwargs)


def _run_loop(loop: str, *, engine: Any, clock: _Clock, name: str = "ds", writes: bool = False) -> ExecutionResult:
    """One statement through the sync or the threaded retry loop, on the test clock."""
    common: dict[str, Any] = dict(
        sql="SELECT 7 AS x", db_type="sqlite", engine=engine, datasource_name=name, clock=clock, writes=writes,
    )
    if loop == "sync":
        return client_module._execute_with_retry_sync(**common, sleep=clock.sleep)
    return asyncio.run(client_module._execute_with_retry_threaded(**common, sleep=clock.asleep, run=_inline))


class _FlakyServer:
    """A Tier-2 datasource's engine whose first connection attempts fail as scripted; later ones reach SQLite."""

    def __init__(self, engine: sa.Engine, *, ds: DatasourceConfig, script: list[tuple[Exception, float]]) -> None:
        self.engine, self.ds, self.clock = engine, ds, _Clock()
        self.attempts = 0
        self.retries = 0
        self._script = iter(script)
        sa_dialect: Any = engine.dialect
        real_connect = sa_dialect.connect

        def _connect(*cargs: Any, **cparams: Any) -> Any:
            self.attempts += 1
            failure, took = next(self._script, (None, 0.0))
            self.clock.now += took
            if failure is not None:
                raise failure
            return real_connect(*cargs, **cparams)

        sa_dialect.connect = _connect
        engine_factory._attach_connect_failure_listener(
            engine=engine, datasource=ds, dialect=dialect_for_ds_type(ds.type),
        )

    def run(self, loop: str, *, writes: bool = False) -> ExecutionResult:
        with _retry_probe() as probe:
            try:
                return _run_loop(loop, engine=self.engine, clock=self.clock, name=self.ds.name, writes=writes)
            finally:
                self.retries = _retries(probe)


_Flaky = Callable[..., _FlakyServer]


@pytest.fixture
def flaky(tmp_path: Path) -> Iterator[_Flaky]:
    """``flaky(ds_type, *failures, took=0, **fields)``: a server failing its first attempts, each after ``took`` s."""
    with contextlib.ExitStack() as stack:
        def _make(ds_type: str, *failures: Exception, took: float = 0.0, **fields: Any) -> _FlakyServer:
            engine = stack.enter_context(disposable_engine(f"sqlite:///{tmp_path / 'db.sqlite'}", poolclass=NullPool))
            return _FlakyServer(engine, ds=_ds(ds_type, **fields), script=[(f, took) for f in failures])

        yield _make


@pytest.mark.parametrize("writes", [False, True], ids=["read", "write"])
@pytest.mark.parametrize("loop", _LOOPS)
def test_a_refused_connection_is_retried_and_then_succeeds(flaky: _Flaky, loop: str, writes: bool) -> None:
    server = flaky("spark", _refused())
    assert server.run(loop, writes=writes).rows == [{"x": 7}]
    assert (server.attempts, server.clock.sleeps, server.retries) == (2, [1.0], 1)


@pytest.mark.parametrize("loop", _LOOPS)
def test_a_server_that_keeps_refusing_fails_after_three_attempts(flaky: _Flaky, loop: str) -> None:
    server = flaky("presto", _refused(), _refused(), _refused(), _refused())
    with pytest.raises(DatabaseUnavailable) as raised:
        server.run(loop)
    assert (server.attempts, server.clock.sleeps, server.retries) == (3, [1.0, 2.0], 2)
    message = str(raised.value)
    assert all(part in message for part in ("presto_ds", "30", "connect_timeout"))


@pytest.mark.parametrize("loop", _LOOPS)
def test_a_server_that_does_not_answer_is_not_retried(flaky: _Flaky, loop: str) -> None:
    server = flaky("oracle", _silent(), _silent(), _silent())
    with pytest.raises(DatabaseUnavailable):
        server.run(loop)
    assert (server.attempts, server.clock.sleeps, server.retries) == (1, [], 0)


@pytest.mark.parametrize("writes", [False, True], ids=["read", "write"])
@pytest.mark.parametrize("loop", _LOOPS)
@pytest.mark.parametrize(
    ("connect_timeout", "took", "attempts", "sleeps"),
    [(2, 0.0, 2, [1.0]), (3, 0.0, 3, [1.0, 2.0]), (3, 0.001, 2, [1.0]), (3, 3.0, 1, [])],
    ids=["third-wait-ends-after-the-limit", "wait-ends-exactly-at-the-limit", "wait-ends-just-after-the-limit",
         "first-attempt-used-the-limit"],
)
def test_a_retry_never_starts_after_the_connect_limit(
    flaky: _Flaky, loop: str, writes: bool, connect_timeout: int, took: float, attempts: int, sleeps: list[float],
) -> None:
    server = flaky("spark", _refused(), _refused(), _refused(), took=took, connect_timeout=connect_timeout)
    with pytest.raises(DatabaseUnavailable):
        server.run(loop, writes=writes)
    assert (server.attempts, server.clock.sleeps, server.retries) == (attempts, sleeps, len(sleeps))


@pytest.mark.parametrize("writes", [False, True], ids=["read", "write"])
@pytest.mark.parametrize("loop", _LOOPS)
def test_a_wait_that_overruns_the_limit_starts_no_attempt(flaky: _Flaky, loop: str, writes: bool) -> None:
    server = flaky("spark", _refused(), _refused(), _refused(), connect_timeout=2)
    server.clock = _LateClock(late=1.5)
    with pytest.raises(DatabaseUnavailable):
        server.run(loop, writes=writes)
    assert (server.attempts, server.clock.sleeps, server.retries) == (1, [1.0], 0)


@pytest.mark.parametrize("writes", [False, True], ids=["read", "write"])
@pytest.mark.parametrize("loop", _LOOPS)
@pytest.mark.parametrize(("reason", "attempts"), [("FAILED_TO_CONNECT", 3), ("NO_ANSWER", 1), (None, 1)])
def test_two_failures_with_the_same_message(
    monkeypatch: pytest.MonkeyPatch, loop: str, writes: bool, reason: str | None, attempts: int,
) -> None:
    calls: list[int] = []

    def _fail(**_kwargs: Any) -> Any:
        calls.append(1)
        how = getattr(sql_errors.ConnectFailure, reason) if reason else None
        raise DatabaseUnavailable("could not connect", reason=how, connect_limit=30.0)

    monkeypatch.setattr(client_module, "_execute_sql_sync", _fail)
    clock = _Clock()
    with _retry_probe() as probe:
        with pytest.raises(DatabaseUnavailable):
            _run_loop(loop, engine=_NO_ENGINE, clock=clock, writes=writes)
    assert (len(calls), _retries(probe)) == (attempts, attempts - 1)


@pytest.mark.parametrize(("writes", "attempts"), [(True, 1), (False, 3)], ids=["write", "read"])
@pytest.mark.parametrize("loop", _LOOPS)
def test_a_connection_lost_mid_write_is_not_retried(
    monkeypatch: pytest.MonkeyPatch, loop: str, writes: bool, attempts: int,
) -> None:
    calls: list[int] = []

    def _lost(**_kwargs: Any) -> Any:
        calls.append(1)
        raise OperationalError("INSERT", {}, sqlite3.OperationalError("server closed the connection"))

    monkeypatch.setattr(client_module, "_execute_sql_sync", _lost)
    clock = _Clock()
    with _retry_probe() as probe:
        with pytest.raises(OperationalError):
            _run_loop(loop, engine=_NO_ENGINE, clock=clock, writes=writes)
    assert (len(calls), _retries(probe)) == (attempts, attempts - 1)


@pytest.mark.parametrize("writes", [False, True], ids=["read", "write"])
@pytest.mark.parametrize("loop", _LOOPS)
def test_refused_credentials_are_not_retried(flaky: _Flaky, loop: str, writes: bool) -> None:
    server = flaky("oracle", _rejected(), _rejected(), _rejected())
    with pytest.raises(AuthenticationRefused):
        server.run(loop, writes=writes)
    assert (server.attempts, server.clock.sleeps, server.retries) == (1, [], 0)


@pytest.mark.parametrize("writes", [False, True], ids=["read", "write"])
async def test_cancelling_during_the_wait_starts_no_attempt(flaky: _Flaky, writes: bool) -> None:
    server = flaky("spark", _refused(), _refused(), _refused())
    waiting = asyncio.Event()

    async def _wait_forever(_seconds: float) -> None:
        waiting.set()
        await asyncio.Event().wait()

    with _retry_probe() as probe:
        task = asyncio.create_task(client_module._execute_with_retry_threaded(
            sql="SELECT 7 AS x", db_type="sqlite", engine=server.engine, datasource_name=server.ds.name,
            clock=server.clock, sleep=_wait_forever, run=_inline, writes=writes,
        ))
        await asyncio.wait_for(waiting.wait(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert (server.attempts, _retries(probe)) == (1, 0)


@pytest.mark.parametrize("writes", [False, True], ids=["read", "write"])
def test_cancelling_during_the_sync_wait_starts_no_attempt(flaky: _Flaky, writes: bool) -> None:
    server = flaky("spark", _refused(), _refused(), _refused())

    def _cancelled(_seconds: float) -> None:
        raise asyncio.CancelledError

    with _retry_probe() as probe:
        with pytest.raises(asyncio.CancelledError):
            client_module._execute_with_retry_sync(
                sql="SELECT 7 AS x", db_type="sqlite", engine=server.engine, datasource_name=server.ds.name,
                clock=server.clock, sleep=_cancelled, writes=writes,
            )
    assert (server.attempts, _retries(probe)) == (1, 0)


async def test_a_metadata_read_makes_one_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts = _failing_impyla(monkeypatch, ConnectionRefusedError(111, "Connection refused"))
    client = SlayerSQLClient(_ds("spark"))
    try:
        for read in (client.ping, client.list_schemas):
            before = len(attempts)
            with pytest.raises(DatabaseUnavailable):
                await read()
            assert len(attempts) == before + 1
    finally:
        await client.aclose()
        client.close()


@pytest.mark.parametrize(
    ("failure", "reason"), [(_refused(), "FAILED_TO_CONNECT"), (_silent(), "NO_ANSWER")], ids=["refused", "silent"],
)
def test_the_typed_failure_says_how_the_connection_failed(flaky: _Flaky, failure: Exception, reason: str) -> None:
    server = flaky("spark", failure, connect_timeout=5)
    with pytest.raises(DatabaseUnavailable) as raised:
        server.engine.connect()
    assert raised.value.reason is getattr(sql_errors.ConnectFailure, reason)
    assert raised.value.connect_limit == 5
    chain, cause = [], raised.value.__cause__
    while cause is not None:
        chain.append(cause)
        cause = cause.__cause__
    assert failure in chain
    assert all(part in str(raised.value) for part in ("spark_ds", "5", "connect_timeout"))
