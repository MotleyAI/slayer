"""Live Spark Thrift server smoke suite: a plain server, one over TLS with a private CA, one signing in through LDAP.

Skipped when ``testcontainers`` or impyla is missing, or Docker is unreachable.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.sql import engine_factory
from slayer.sql.dialects.reflection import is_exact_numeric_db_type
from slayer.sql.client import SlayerSQLClient
from slayer.sql.errors import SqlClientError
from tests._tier2_connect import Pki, make_pki
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("testcontainers.core.container")
impala_dbapi = pytest.importorskip("impala.dbapi")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.core.container import DockerContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.core.network import Network  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.core.waiting_utils import wait_for_logs  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pytestmark = pytest.mark.integration

_IMAGE = "apache/spark:3.5.3"
_LDAP_IMAGE = "osixia/openldap:1.5.0"
_LDAP_PASSWORD = "ldap_admin_pw"
_KEYSTORE = "/opt/spark/conf/keystore.p12"
_KEYSTORE_PASSWORD = "changeit"
_PORT = 10000

_SEED = [
    "CREATE DATABASE IF NOT EXISTS slayer",
    "CREATE TABLE slayer.orders (id BIGINT, status STRING, amount DECIMAL(12,2)) USING parquet",
    "INSERT INTO slayer.orders VALUES (1, 'paid', 100.25), (2, 'paid', 200.50), (3, 'open', 50.00)",
]


@pytest.fixture(scope="module", autouse=True)
def _docker_available_or_skip() -> None:
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        pytest.skip(f"Docker not available: {exc}")


def _thrift_server(*hiveconf: str) -> DockerContainer:
    options = " ".join(f"--hiveconf {c}" for c in hiveconf)
    return (
        DockerContainer(_IMAGE)
        .with_exposed_ports(_PORT)
        .with_command(["/bin/bash", "-c", f"SPARK_NO_DAEMONIZE=true /opt/spark/sbin/start-thriftserver.sh {options}"])
    )


def _started(container: DockerContainer) -> tuple[str, int]:
    wait_for_logs(container, "HiveThriftServer2 started", timeout=240)
    return container.get_container_host_ip(), int(container.get_exposed_port(_PORT))


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


# ---------------------------------------------------------------------------
# A plain server: connect, ingest one schema, run one aggregate
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def spark_server() -> Iterator[tuple[str, int]]:
    with _thrift_server() as container:
        host, port = _started(container)
        conn = impala_dbapi.connect(host=host, port=port, auth_mechanism="PLAIN", user="seed", password="x")
        try:
            cursor = conn.cursor()
            for statement in _SEED:
                cursor.execute(statement)
        finally:
            conn.close()
        yield host, port


def _datasource(host: str, port: int, *, name: str = "spark_live", **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=name, **{"type": "spark", "host": host, "port": port, "username": "slayer", **overrides})


async def test_spark_runs_end_to_end(spark_server: tuple[str, int]) -> None:
    ds = _datasource(*spark_server, schema_name="slayer")
    result = await ingest_and_aggregate(ds, table="orders", measure="amount:sum", schema="slayer")
    assert set(result.models) == {"orders"}
    assert result.column("orders", "status").type is DataType.TEXT
    amount = result.column("orders", "amount")
    assert amount.type is DataType.DOUBLE
    assert is_exact_numeric_db_type(amount.db_type)
    assert float(result.value()) == pytest.approx(350.75)


# ---------------------------------------------------------------------------
# TLS: the certificate names "localhost" and is signed by a private CA
# ---------------------------------------------------------------------------


def _keystore(pki: Pki, path: Path) -> Path:
    key = serialization.load_pem_private_key(pki.key_pem.encode(), password=None)
    assert isinstance(key, ec.EllipticCurvePrivateKey)
    cert = x509.load_pem_x509_certificate(pki.cert_pem.encode())
    path.write_bytes(pkcs12.serialize_key_and_certificates(
        name=b"spark", key=key, cert=cert, cas=None,
        encryption_algorithm=serialization.BestAvailableEncryption(_KEYSTORE_PASSWORD.encode()),
    ))
    path.chmod(0o644)
    return path


@pytest.fixture(scope="module")
def tls_server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Pki, int]]:
    pki = make_pki(server_hosts=["localhost"])
    keystore = _keystore(pki, tmp_path_factory.mktemp("spark_tls") / "keystore.p12")
    container = _thrift_server(
        "hive.server2.use.SSL=true", f"hive.server2.keystore.path={_KEYSTORE}",
        f"hive.server2.keystore.password={_KEYSTORE_PASSWORD}",
    ).with_volume_mapping(str(keystore), _KEYSTORE, mode="ro")
    with container:
        host, port = _started(container)
        if host != "localhost":
            pytest.skip(f"the TLS checks need the container reachable as localhost, not {host!r}")
        yield pki, port


def _tls_probe(ds: DatasourceConfig) -> None:
    client = SlayerSQLClient(ds)
    try:
        client.execute_sync("SELECT 1 AS one")
    finally:
        client.close()


def test_spark_over_tls_accepts_a_private_ca(tls_server: tuple[Pki, int]) -> None:
    pki, port = tls_server
    _tls_probe(_datasource("localhost", port, tls=True, ca_certificate=pki.ca_pem))


def test_spark_over_tls_rejects_a_certificate_for_another_host(tls_server: tuple[Pki, int]) -> None:
    pki, port = tls_server
    ds = _datasource("127.0.0.1", port, tls=True, ca_certificate=pki.ca_pem)
    with pytest.raises(SqlClientError, match="(?i)certificate|hostname|ssl"):
        _tls_probe(ds)


def test_spark_over_tls_rejects_an_untrusted_ca(tls_server: tuple[Pki, int]) -> None:
    _, port = tls_server
    ds = _datasource("localhost", port, tls=True)
    with pytest.raises(SqlClientError, match="(?i)certificate|ssl"):
        _tls_probe(ds)


# ---------------------------------------------------------------------------
# LDAP sign-in: a wrong password fails cleanly
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def ldap_server() -> Iterator[tuple[str, int]]:
    with Network() as network:
        ldap = (
            DockerContainer(_LDAP_IMAGE)
            .with_env("LDAP_DOMAIN", "example.org").with_env("LDAP_ADMIN_PASSWORD", _LDAP_PASSWORD)
            .with_network(network).with_network_aliases("ldap")
        )
        with ldap:
            wait_for_logs(ldap, "slapd starting", timeout=120)
            spark = _thrift_server(
                "hive.server2.authentication=LDAP", "hive.server2.authentication.ldap.url=ldap://ldap:389",
                "hive.server2.authentication.ldap.userDNPattern=cn=%s,dc=example,dc=org",
            ).with_network(network)
            with spark:
                yield _started(spark)


def test_spark_signs_in_through_ldap(ldap_server: tuple[str, int]) -> None:
    _tls_probe(_datasource(*ldap_server, auth_mechanism="ldap", username="admin", password=_LDAP_PASSWORD))


def test_a_wrong_ldap_password_fails_cleanly(ldap_server: tuple[str, int]) -> None:
    ds = _datasource(*ldap_server, name="spark_wrong", auth_mechanism="ldap", username="admin", password="wrong")
    assert_fails_cleanly(ds, probe="SELECT 1 AS one")
