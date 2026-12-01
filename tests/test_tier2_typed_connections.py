"""Databricks, Oracle, Athena, Presto and Spark connect from typed fields, bounded in time (spec: database/execution)."""

from __future__ import annotations

import socket
import sqlite3
import ssl
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from sqlalchemy.engine.url import make_url

from slayer.core import errors
from slayer.core.models import DatasourceConfig
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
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


def test_a_silent_oracle_host_fails_within_the_limit() -> None:
    ds = _ds("oracle", host="10.255.255.1", connect_timeout=3)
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


def _failing_impyla(monkeypatch: pytest.MonkeyPatch, exc: Exception) -> None:
    impala_dbapi = pytest.importorskip("impala.dbapi")

    def _connect(*_a: Any, **_k: Any) -> Any:
        raise exc

    monkeypatch.setattr(impala_dbapi, "connect", _connect)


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
