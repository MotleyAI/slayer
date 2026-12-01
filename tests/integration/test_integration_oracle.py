"""Live Oracle smoke suite on 23ai and 21c, from typed fields.

Skipped when ``testcontainers[oracle]`` or ``oracledb`` is missing, or Docker is unreachable.
"""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.sql import engine_factory
from slayer.sql.dialects.reflection import is_exact_numeric_db_type
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("testcontainers.oracle")
oracledb = pytest.importorskip("oracledb")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.oracle import OracleDbContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pytestmark = pytest.mark.integration

_USER, _PASSWORD = "slayer", "slayer_pw"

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


@pytest.fixture(scope="module", params=sorted(_IMAGES), ids=lambda image: image.split(":")[0].rsplit("-", 1)[-1])
def oracle(request: pytest.FixtureRequest) -> Iterator[_Server]:
    service_name = _IMAGES[request.param]
    with OracleDbContainer(request.param, username=_USER, password=_PASSWORD) as container:
        server = _Server(container, service_name=service_name)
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
    result = await ingest_and_aggregate(oracle.datasource(), table="orders", measure="amount:sum")
    assert result.column("orders", "status").type is DataType.TEXT
    amount = result.column("orders", "amount")
    assert amount.type is DataType.DOUBLE
    assert is_exact_numeric_db_type(amount.db_type)
    assert float(result.value()) == pytest.approx(350.75)


def test_a_wrong_oracle_password_fails_cleanly(oracle: _Server) -> None:
    assert_fails_cleanly(oracle.datasource(name="ora_wrong", password="not-the-password"), probe="SELECT 1 FROM dual")
