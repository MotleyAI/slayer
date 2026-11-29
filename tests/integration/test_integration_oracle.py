"""Live Oracle smoke suite on 23ai (session read-only) and 21c (per-transaction read-only), from typed fields.

Skipped when ``testcontainers[oracle]`` or ``oracledb`` is missing, or Docker is unreachable.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import DBAPIError

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("testcontainers.oracle")
oracledb = pytest.importorskip("oracledb")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.oracle import OracleDbContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pytestmark = pytest.mark.integration

_USER, _PASSWORD = "slayer", "slayer_pw"

# image → (service name of its default pluggable database, whether the server has a session read-only mode)
_IMAGES = {
    "gvenzl/oracle-free:23-slim-faststart": ("FREEPDB1", True),
    "gvenzl/oracle-xe:21-slim": ("XEPDB1", False),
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
    def __init__(self, container: Any, *, service_name: str, session_read_only: bool) -> None:
        self.host = container.get_container_host_ip()
        self.port = int(container.get_exposed_port(1521))
        self.service_name = service_name
        self.session_read_only = session_read_only
        self.system_password = container.oracle_password

    def datasource(self, name: str = "ora", **overrides: Any) -> DatasourceConfig:
        fields: dict[str, Any] = dict(
            type="oracle", host=self.host, port=self.port, username=_USER, password=_PASSWORD,
            service_name=self.service_name,
        )
        return DatasourceConfig(name=name, **{**fields, **overrides})

    def url(self) -> str:
        return f"oracle+oracledb://{_USER}:{_PASSWORD}@{self.host}:{self.port}/?service_name={self.service_name}"

    def system_connection(self) -> Any:
        return oracledb.connect(
            user="system", password=self.system_password, host=self.host, port=self.port,
            service_name=self.service_name,
        )


@pytest.fixture(scope="module", params=sorted(_IMAGES), ids=lambda image: image.split(":")[0].rsplit("-", 1)[-1])
def oracle(request: pytest.FixtureRequest) -> Iterator[_Server]:
    service_name, session_read_only = _IMAGES[request.param]
    with OracleDbContainer(request.param, username=_USER, password=_PASSWORD) as container:
        server = _Server(container, service_name=service_name, session_read_only=session_read_only)
        conn = oracledb.connect(
            user=_USER, password=_PASSWORD, host=server.host, port=server.port, service_name=service_name,
        )
        try:
            with conn.cursor() as cur:
                for statement in _SEED:
                    cur.execute(statement)
            conn.commit()
        finally:
            conn.close()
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
    result = await ingest_and_aggregate(oracle.datasource(), table="orders", metric="sum({t}.amount)")
    assert result.field("orders", "status").datatype is DataType.STRING
    assert result.field("orders", "amount").datatype is DataType.DECIMAL
    assert float(result.value()) == pytest.approx(350.75)


def test_a_wrong_oracle_password_fails_cleanly(oracle: _Server) -> None:
    assert_fails_cleanly(oracle.datasource(name="ora_wrong", password="not-the-password"), probe="SELECT 1 FROM dual")


# ---------------------------------------------------------------------------
# Every transaction SLayer opens is read-only
# ---------------------------------------------------------------------------


def _insert(engine: sa.Engine) -> None:
    """A write; rolled back if it gets through, so the next probe sees the seeded rows."""
    with engine.connect() as conn:
        try:
            conn.exec_driver_sql("INSERT INTO orders VALUES (99, 'x', 1)")
        finally:
            conn.rollback()


def _insert_after_invalidate(engine: sa.Engine) -> None:
    with engine.connect() as conn:
        conn.exec_driver_sql("SELECT 1 FROM dual")
        conn.invalidate()
    _insert(engine)


def _read_only_error(server: _Server) -> str:
    return "ORA-28193" if server.session_read_only else "ORA-01456"


@pytest.mark.parametrize("write", [_insert, _insert_after_invalidate], ids=["fresh", "replacement"])
@pytest.mark.parametrize("form", ["fields", "connection_string"])
def test_oracle_refuses_writes(oracle: _Server, form: str, write: Any) -> None:
    ds = oracle.datasource() if form == "fields" else DatasourceConfig(
        name="ora_url", type="oracle", connection_string=oracle.url(),
    )
    engine = engine_factory.get_engine(ds)
    with pytest.raises(DBAPIError, match=_read_only_error(oracle)):
        write(engine)


def test_queries_still_run_on_a_read_only_engine(oracle: _Server) -> None:
    client = SlayerSQLClient(oracle.datasource())
    try:
        rows = client.execute_sync("SELECT COUNT(*) AS n FROM orders").rows
    finally:
        client.close()
    assert [{k.lower(): v for k, v in r.items()} for r in rows] == [{"n": 3}]


def _execute_count(server: _Server, sid: int) -> int:
    conn = server.system_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT s.value FROM v$sesstat s JOIN v$statname n ON s.statistic# = n.statistic# "
                "WHERE n.name = 'execute count' AND s.sid = :sid", sid=sid,
            )
            (value,) = cur.fetchone()
    finally:
        conn.close()
    return int(value)


def test_session_read_only_costs_no_statement(oracle: _Server) -> None:
    if not oracle.session_read_only:
        pytest.skip("this server starts each transaction read-only, one statement each")
    client = SlayerSQLClient(oracle.datasource())
    try:
        (row,) = client.execute_sync("SELECT SYS_CONTEXT('USERENV', 'SID') AS sid FROM dual").rows
        sid = int(next(iter(row.values())))
        before = _execute_count(oracle, sid)
        for n in range(3):
            client.execute_sync(f"SELECT {n} AS n FROM dual")
        after = _execute_count(oracle, sid)
    finally:
        client.close()
    assert after - before == 3
