"""Live Spark Thrift server smoke suite: a plain server, one over TLS with a private CA, one signing in through LDAP.

Skipped when ``testcontainers`` or impyla is missing, or Docker is unreachable.
"""

from __future__ import annotations

import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import SqlClientError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.live_schema.schema_drift import IdempotentIngestResult, validate_datasource
from slayer.sql.dialects.reflection import TableLocation
from slayer.storage.yaml_storage import YAMLStorage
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
    "CREATE DATABASE IF NOT EXISTS INFORMATION_SCHEMA",
    "CREATE TABLE information_schema.events (id BIGINT, kind STRING, amount DECIMAL(12,2)) USING parquet",
    "INSERT INTO information_schema.events VALUES (1, 'click', 10.00), (2, 'view', 5.50)",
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
    result = await ingest_and_aggregate(ds, table="orders", metric="sum({t}.amount)", schema="slayer")
    assert set(result.datasets) == {"orders"}
    assert result.field("orders", "status").datatype is DataType.STRING
    assert result.field("orders", "amount").datatype is DataType.DECIMAL
    assert float(result.value()) == pytest.approx(350.75)


# ---------------------------------------------------------------------------
# Names: no system database; database and table names compare lower-cased (spec: models/ingest-scope,
# models/table-names)
# ---------------------------------------------------------------------------


class _Ingested:
    """One ingest pass: its result, the datasets by ``sql_table``, and one aggregate per queried dataset."""

    def __init__(self, result: IdempotentIngestResult, datasets: dict[str, SlayerDataset], sums: dict[str, Any]):
        self.result = result
        self.datasets = datasets
        self.sums = sums


async def _ingest(ds: DatasourceConfig, *, sum_of: tuple[str, ...] = (), **scope: Any) -> _Ingested:
    """Ingest ``ds`` with ``scope`` (``schemas`` / ``all_schemas``), then ``sum(amount)`` over each ``sum_of`` table."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(ds)
        engine = SlayerQueryEngine(storage=storage)
        try:
            result = await ingest_datasource_idempotent(datasource=ds, storage=storage, client=engine.client_for(ds),
                                                        **scope)
            stored = [d for n in await storage.list_datasets(data_source=ds.name)
                      if (d := await storage.get_dataset(n, data_source=ds.name))]
            datasets = {d.source_table(): d for d in stored if d.source_table()}
            sums: dict[str, Any] = {}
            for table in sum_of:
                name = datasets[table].name
                rows = (await engine.execute(query=SlayerQuery.model_validate({
                    "population": name, "metrics": [{"metric": f"sum({name}.amount)"}]}))).data
                ((sums[table],),) = [tuple(row.values()) for row in rows]
        finally:
            await engine.aclose()
            engine.close()
    return _Ingested(result=result, datasets=datasets, sums=sums)


def _types(dataset: SlayerDataset) -> dict[str, DataType | None]:
    return {f.name.lower(): f.datatype for f in dataset.fields}


_EVENTS = "information_schema.events"
_EVENTS_TYPES = {"id": DataType.INTEGER, "kind": DataType.STRING, "amount": DataType.DECIMAL}


async def test_all_schemas_ingests_a_user_information_schema(spark_server: tuple[str, int]) -> None:
    """Spec: models/ingest-scope › A Spark user database named information_schema is ingested."""
    ingested = await _ingest(_datasource(*spark_server, schema_name="default"), all_schemas=True, sum_of=(_EVENTS,))
    assert {_EVENTS, "slayer.orders"} <= set(ingested.datasets)
    assert _types(ingested.datasets[_EVENTS]) == _EVENTS_TYPES
    assert ingested.result.skipped_schemas == []
    assert float(ingested.sums[_EVENTS]) == pytest.approx(15.50)


@pytest.mark.parametrize("requested", ["information_schema", "INFORMATION_SCHEMA"])
async def test_a_requested_information_schema_is_ingested(spark_server: tuple[str, int], requested: str) -> None:
    """Spec: models/ingest-scope › A Spark user database named information_schema is ingested."""
    ingested = await _ingest(_datasource(*spark_server, schema_name="slayer"), schemas=[requested],
                             sum_of=(_EVENTS,))
    assert set(ingested.datasets) == {_EVENTS}
    assert _types(ingested.datasets[_EVENTS]) == _EVENTS_TYPES
    assert ingested.result.skipped_schemas == []
    assert float(ingested.sums[_EVENTS]) == pytest.approx(15.50)


async def test_a_request_in_another_case_is_the_listed_database(spark_server: tuple[str, int]) -> None:
    """Spec: models/table-names › A request in another case on Spark."""
    ingested = await _ingest(_datasource(*spark_server, schema_name="default"), schemas=["SLAYER"])
    assert set(ingested.datasets) == {"slayer.orders"}
    assert ingested.result.skipped_schemas == []


def _field(name: str, datatype: DataType) -> DatasetField:
    return DatasetField(name=name, expression=name, datatype=datatype)


async def _drift(ds: DatasourceConfig, datasets: list[SlayerDataset]) -> list[Any]:
    client = SlayerSQLClient(datasource=ds)
    try:
        return await validate_datasource(datasource=ds, datasets=datasets, client=client)
    finally:
        await client.aclose()
        client.close()


async def test_the_drift_check_reads_a_default_named_information_schema(spark_server: tuple[str, int]) -> None:
    """Spec: models/ingest-scope › The drift check reads a Spark default database named information_schema."""
    ds = _datasource(*spark_server, schema_name="information_schema")
    events = SlayerDataset(name="events", source="events", data_source=ds.name, fields=[
        _field("id", DataType.INTEGER), _field("kind", DataType.STRING), _field("amount", DataType.DECIMAL)])
    ghost = SlayerDataset(name="events_ghost", source="events", data_source=ds.name, fields=[
        _field("id", DataType.INTEGER), _field("ghost", DataType.STRING)])
    entries = await _drift(ds, [events, ghost])
    assert [(e.dataset_name, e.tool, e.remove.fields) for e in entries] == [
        ("events_ghost", "edit_dataset", ["ghost"])]


async def test_a_case_differing_stored_table_name(spark_server: tuple[str, int]) -> None:
    """Spec: models/table-names › A case-differing stored table name on Spark."""
    ds = _datasource(*spark_server, name="spark_case", schema_name="default")
    orders = SlayerDataset(name="orders", source='"SLAYER"."ORDERS"', data_source=ds.name, fields=[
        _field("id", DataType.INTEGER), _field("status", DataType.STRING), _field("amount", DataType.DECIMAL)])
    assert await _drift(ds, [orders]) == []
    client = SlayerSQLClient(datasource=ds)
    try:
        with engine_factory.get_engine(ds).connect() as conn:
            assert not client._absent(conn, TableLocation(name="ORDERS", schema_name="SLAYER"))
    finally:
        client.close()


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
