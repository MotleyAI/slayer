"""Typed-field connection test helpers: what a driver's ``connect`` receives (nothing is sent), test certificates, CA files."""

from __future__ import annotations

import datetime as _dt
import ipaddress
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import sqlalchemy as sa
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from pydantic import BaseModel, ConfigDict

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory


NEW_FIELDS = (
    "catalog", "http_path", "client_id", "client_secret", "service_name", "sid", "tls", "ca_certificate", "region",
    "s3_staging_dir", "workgroup", "transport", "auth_mechanism", "connect_timeout",
)

DBX_HOST = "adb-123.4.azuredatabricks.net"
DBX_PATH = "/sql/1.0/warehouses/abc"

FIELDS: dict[str, dict[str, Any]] = {
    "databricks": dict(type="databricks", host=DBX_HOST, http_path=DBX_PATH, catalog="main", schema_name="sales",
                       password="dapi-token"),
    "oracle": dict(type="oracle", host="ora.example", port=1521, username="u", password="p", service_name="s"),
    "athena": dict(type="athena", region="eu-west-1", username="AKIAKEY", password="aws/secret+key",
                   s3_staging_dir="s3://results/", schema_name="sales"),
    "presto": dict(type="presto", host="presto.example", port=8080, username="u", catalog="hive", schema_name="default"),
    "spark": dict(type="spark", host="spark.example", port=10000, username="u", schema_name="default"),
    "motherduck": dict(type="motherduck", region="eu-central-1", password="md-tok/en@1", database="sales"),
    "redshift": dict(type="redshift", host="wg.example.eu-central-1.redshift-serverless.amazonaws.com",
                     database="dev", username="u", password="p"),
}

#: The fewest fields each typed-field type saves with: no namespace, so generated SQL is what a bare type gives.
_MINIMUM: dict[str, tuple[str, ...]] = {
    "databricks": ("host", "http_path", "password"),
    "oracle": ("host", "username", "password", "service_name"),
    "athena": ("region", "username", "password", "s3_staging_dir"),
    "presto": ("host", "username"),
    "spark": ("host", "username"),
    "motherduck": ("region", "password", "database"),
    "redshift": ("host", "database", "username", "password"),
}


def minimal_fields(ds_type: str | None) -> dict[str, Any]:
    """The connection fields a ``ds_type`` datasource needs to save; none for the other types."""
    key = ds_type or ""
    return {f: FIELDS[key][f] for f in _MINIMUM.get(key, ())}


RAW_URLS: dict[str, str] = {
    "databricks": f"databricks://token:t@{DBX_HOST}?http_path={DBX_PATH}&catalog=c&schema=s",
    "oracle": "oracle+oracledb://u:p@ora.example:1521/?service_name=s",
    "athena": "awsathena+rest://K:S@athena.us-east-1.amazonaws.com:443/d?s3_staging_dir=s3%3A%2F%2Fb%2F",
    "presto": "presto://u@presto.example:8080/hive/default",
    "spark": "impala://u@spark.example:10000/default",
    "motherduck": "postgresql+psycopg://postgres:url-token@pg.eu-central-1-aws.motherduck.com:5432/sales"
                  "?sslmode=verify-full",
}


class _Captured(Exception):
    """Raised by the ``do_connect`` probe once the driver arguments are recorded."""


def connect_kwargs(engine: sa.Engine) -> dict[str, Any]:
    """The keyword arguments ``engine``'s next new connection passes to its driver's ``connect``."""
    seen: dict[str, Any] = {}
    dialect: Any = engine.dialect
    real_connect = dialect.connect

    def _probe(*_cargs: Any, **cparams: Any) -> None:
        seen.update(cparams)
        raise _Captured

    dialect.connect = _probe
    try:
        engine.connect().close()
    except _Captured:
        pass
    finally:
        dialect.connect = real_connect
    assert seen, "the engine reached its driver without the probe"
    return seen


def datasource_kwargs(ds: DatasourceConfig) -> dict[str, Any]:
    """``connect_kwargs`` of the engine SLayer builds for ``ds``."""
    return connect_kwargs(engine_factory.get_engine(ds))


def files_holding(root: Path, text: str) -> list[Path]:
    """Every file under ``root`` whose content contains ``text``."""
    found = []
    for path in root.rglob("*"):
        try:
            if path.is_file() and text in path.read_text(errors="ignore"):
                found.append(path)
        except OSError:
            continue
    return found


class Pki(BaseModel):
    """A private CA and one server certificate it signed, all PEM."""

    model_config = ConfigDict(frozen=True)

    ca_pem: str
    cert_pem: str
    key_pem: str


def _name(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _san(hosts: Sequence[str]) -> x509.SubjectAlternativeName:
    entries: list[x509.GeneralName] = []
    for host in hosts:
        try:
            entries.append(x509.IPAddress(ipaddress.ip_address(host)))
        except ValueError:
            entries.append(x509.DNSName(host))
    return x509.SubjectAlternativeName(entries)


def make_pki(*, server_hosts: Sequence[str], ca_name: str = "SLayer test CA") -> Pki:
    """A fresh private CA and a server certificate for ``server_hosts`` signed by it."""
    now = _dt.datetime.now(_dt.timezone.utc)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(_name(ca_name)).issuer_name(_name(ca_name))
        .public_key(ca_key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - _dt.timedelta(days=1)).not_valid_after(now + _dt.timedelta(days=30))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    key = ec.generate_private_key(ec.SECP256R1())
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name(server_hosts[0])).issuer_name(ca_cert.subject)
        .public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - _dt.timedelta(days=1)).not_valid_after(now + _dt.timedelta(days=30))
        .add_extension(_san(server_hosts), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    return Pki(
        ca_pem=ca_cert.public_bytes(serialization.Encoding.PEM).decode(),
        cert_pem=cert.public_bytes(serialization.Encoding.PEM).decode(),
        key_pem=key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption(),
        ).decode(),
    )
