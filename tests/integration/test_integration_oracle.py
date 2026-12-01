"""Live Oracle smoke suite on 23ai and 21c, from typed fields.

Skipped when ``testcontainers[oracle]`` or ``oracledb`` is missing, or Docker is unreachable.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
from sqlalchemy.pool import QueuePool

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.sql import engine_factory
from slayer.sql.client import SlayerSQLClient
from slayer.sql.dialects.reflection import is_exact_numeric_db_type
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("testcontainers.oracle")
oracledb = pytest.importorskip("oracledb")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.oracle import OracleDbContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pytestmark = pytest.mark.integration

_USER, _PASSWORD = "slayer", "slayer_pw"
# Owns no tables; reads ``_USER``'s.
_READER, _READER_PASSWORD = "reader", "reader_pw"
_QUOTED_SCHEMA = "Sales Data"

_SECOND_USER = [
    f"CREATE USER {_READER} IDENTIFIED BY {_READER_PASSWORD}",
    f"GRANT CREATE SESSION TO {_READER}",
    f"GRANT SELECT ON {_USER}.orders TO {_READER}",
    f'CREATE USER "{_QUOTED_SCHEMA}" IDENTIFIED BY {_READER_PASSWORD}',
]
_CURRENT_SCHEMA = "SELECT SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA') AS s FROM dual"

# image → service name of its default pluggable database
_IMAGES = {
    "gvenzl/oracle-free:23-slim-faststart": "FREEPDB1",
    "gvenzl/oracle-xe:21-slim": "XEPDB1",
}

_SEED = [
    "CREATE TABLE orders (id NUMBER(10) PRIMARY KEY, status VARCHAR2(20), amount NUMBER(12,2))",
    "INSERT INTO orders VALUES (1, 'paid', 100.25)",
    "INSERT INTO orders VALUES (2, 'paid', 200.50)",
    "INSERT INTO orders VALUES (3, 'open', 50.00)",
]


@pytest.fixture(scope="module", autouse=True)
def _docker_available_or_skip() -> None:
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        pytest.skip(f"Docker not available: {exc}")


class _Server:
    def __init__(self, container: Any, *, service_name: str) -> None:
        self.host = container.get_container_host_ip()
        self.port = int(container.get_exposed_port(1521))
        self.service_name = service_name

    def datasource(self, name: str = "ora", **overrides: Any) -> DatasourceConfig:
        fields: dict[str, Any] = dict(
            type="oracle", host=self.host, port=self.port, username=_USER, password=_PASSWORD,
            service_name=self.service_name,
        )
        return DatasourceConfig(name=name, **{**fields, **overrides})

    def reader(self, name: str = "ora_reader", **overrides: Any) -> DatasourceConfig:
        return self.datasource(name=name, username=_READER, password=_READER_PASSWORD, **overrides)


def _run_all(statements: list[str], **connect: Any) -> None:
    conn = oracledb.connect(**connect)
    try:
        with conn.cursor() as cur:
            for statement in statements:
                cur.execute(statement)
        conn.commit()
    finally:
        conn.close()


@pytest.fixture(scope="module", params=sorted(_IMAGES), ids=lambda image: image.split(":")[0].rsplit("-", 1)[-1])
def oracle(request: pytest.FixtureRequest) -> Iterator[_Server]:
    service_name = _IMAGES[request.param]
    with OracleDbContainer(request.param, username=_USER, password=_PASSWORD) as container:
        server = _Server(container, service_name=service_name)
        target = dict(host=server.host, port=server.port, service_name=service_name)
        _run_all(_SEED, user=_USER, password=_PASSWORD, **target)
        _run_all(_SECOND_USER, user="system", password=container.oracle_password, **target)
        yield server


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


# ---------------------------------------------------------------------------
# Connect, ingest one schema, run one aggregate
# ---------------------------------------------------------------------------


async def test_oracle_runs_end_to_end(oracle: _Server) -> None:
    result = await ingest_and_aggregate(oracle.datasource(), table="orders", measure="amount:sum")
    assert result.column("orders", "status").type is DataType.TEXT
    amount = result.column("orders", "amount")
    assert amount.type is DataType.DOUBLE
    assert is_exact_numeric_db_type(amount.db_type)
    assert float(result.value()) == pytest.approx(350.75)


def test_a_wrong_oracle_password_fails_cleanly(oracle: _Server) -> None:
    assert_fails_cleanly(oracle.datasource(name="ora_wrong", password="not-the-password"), probe="SELECT 1 FROM dual")


# ---------------------------------------------------------------------------
# schema_name is each connection's current schema
# ---------------------------------------------------------------------------


def _values(ds: DatasourceConfig, *statements: str) -> list[Any]:
    """The single value each of ``statements`` returns, run in order through one client."""
    client = SlayerSQLClient(ds)
    try:
        found = []
        for statement in statements:
            (row,) = client.execute_sync(statement).rows
            (value,) = row.values()
            found.append(value)
        return found
    finally:
        client.close()


def test_unqualified_names_resolve_in_the_schema(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name=_USER), "SELECT COUNT(*) AS n FROM orders") == [3]


def test_a_plain_name_is_read_as_oracle_reads_it(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name="slayer"), _CURRENT_SCHEMA) == ["SLAYER"]


def test_any_other_name_is_taken_as_written(oracle: _Server) -> None:
    assert _values(oracle.reader(schema_name=_QUOTED_SCHEMA), _CURRENT_SCHEMA) == [_QUOTED_SCHEMA]


def test_the_schema_applies_with_a_connection_string(oracle: _Server) -> None:
    url = (
        f"oracle+oracledb://{_READER}:{_READER_PASSWORD}@{oracle.host}:{oracle.port}/"
        f"?service_name={oracle.service_name}"
    )
    ds = DatasourceConfig(name="ora_raw", type="oracle", connection_string=url, schema_name="slayer")
    assert _values(ds, _CURRENT_SCHEMA, "SELECT COUNT(*) AS n FROM orders") == ["SLAYER", 3]


async def test_ingestion_with_no_schema_given_uses_it(oracle: _Server) -> None:
    ds = oracle.reader(schema_name=_USER)
    result = await ingest_and_aggregate(ds, table="orders", measure="amount:sum")
    assert float(result.value()) == pytest.approx(350.75)
    client = SlayerSQLClient(ds)
    try:
        default = await client.default_schema()
    finally:
        await client.aclose()
        client.close()
    assert default is not None
    assert default.upper() == "SLAYER"


def test_a_reused_connection_keeps_the_schema(oracle: _Server) -> None:
    stray = f"ALTER SESSION SET CURRENT_SCHEMA = {_READER}"
    ds = oracle.reader(schema_name=_USER)
    client = SlayerSQLClient(ds)
    try:
        client.execute_sync(stray)
        (row,) = client.execute_sync(_CURRENT_SCHEMA).rows
    finally:
        client.close()
    assert list(row.values()) == ["SLAYER"]
    pool = engine_factory.get_engine(ds).pool
    assert isinstance(pool, QueuePool)
    assert pool.checkedin() == 1


def test_a_schema_that_does_not_exist_fails_cleanly(oracle: _Server) -> None:
    ds = oracle.reader(name="ora_missing", schema_name="no_such_schema")
    assert "schema_name" in str(assert_fails_cleanly(ds, probe="SELECT 1 FROM dual"))


def test_no_schema_set_keeps_the_users_own(oracle: _Server) -> None:
    assert _values(oracle.reader(), _CURRENT_SCHEMA) == [_READER.upper()]
