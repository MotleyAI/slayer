"""Live PrestoDB smoke suite: a ``memory`` table with bounded strings, decimals and arrays, and ``tpch``.

Skipped when ``testcontainers`` or PyHive is missing, or Docker is unreachable.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.sql import engine_factory
from slayer.sql.client import SlayerSQLClient
from slayer.sql.dialects.reflection import TableLocation, is_exact_numeric_db_type
from tests.integration._tier2_smoke import ingest_and_aggregate

pytest.importorskip("testcontainers.core.container")
presto = pytest.importorskip("pyhive.presto")

import docker  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.core.container import DockerContainer  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above
from testcontainers.core.waiting_utils import wait_for_logs  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pytestmark = pytest.mark.integration

_IMAGE = "prestodb/presto:0.300"
_USER = "slayer"

_SEED = [
    "CREATE SCHEMA memory.slayer",
    "CREATE TABLE memory.slayer.orders (id bigint, status varchar(25), amount decimal(12,2), tags array(bigint))",
    "INSERT INTO memory.slayer.orders VALUES "
    "(1, 'paid', DECIMAL '100.25', ARRAY[1, 2]), (2, 'paid', DECIMAL '200.50', ARRAY[3]), "
    "(3, 'open', DECIMAL '50.00', ARRAY[])",
]


@pytest.fixture(scope="module", autouse=True)
def _docker_available_or_skip() -> None:
    try:
        docker.from_env().ping()
    except Exception as exc:  # pragma: no cover — exercised on local dev
        pytest.skip(f"Docker not available: {exc}")


def _run_once_workers_join(cursor: Any, statement: str, *, deadline: float) -> None:
    """``SERVER STARTED`` precedes the memory connector seeing a worker: it refuses with ``NO_NODES_AVAILABLE``
    and no side effect until then."""
    while True:
        try:
            cursor.execute(statement)
            cursor.fetchall()
            return
        except presto.DatabaseError as exc:
            if "NO_NODES_AVAILABLE" not in str(exc) or time.monotonic() > deadline:
                raise
        time.sleep(1)


@pytest.fixture(scope="module")
def presto_server() -> Iterator[tuple[str, int]]:
    with DockerContainer(_IMAGE).with_exposed_ports(8080) as container:
        wait_for_logs(container, "SERVER STARTED", timeout=240)
        host, port = container.get_container_host_ip(), int(container.get_exposed_port(8080))
        conn = presto.connect(
            host=host, port=port, username=_USER, catalog="memory", schema="default", requests_kwargs={"timeout": 30},
        )
        try:
            cursor = conn.cursor()
            deadline = time.monotonic() + 120
            for statement in _SEED:
                _run_once_workers_join(cursor, statement, deadline=deadline)
        finally:
            conn.close()
        yield host, port


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


def _datasource(server: tuple[str, int], **overrides: Any) -> DatasourceConfig:
    host, port = server
    fields: dict[str, Any] = dict(type="presto", host=host, port=port, username=_USER, catalog="memory",
                                  schema_name="slayer")
    return DatasourceConfig(name="presto_live", **{**fields, **overrides})


async def test_presto_runs_end_to_end_with_its_column_types(presto_server: tuple[str, int]) -> None:
    result = await ingest_and_aggregate(_datasource(presto_server), table="orders", measure="amount:sum")
    assert result.column("orders", "status").type is DataType.TEXT
    amount = result.column("orders", "amount")
    assert amount.type is DataType.DOUBLE
    assert is_exact_numeric_db_type(amount.db_type)
    tags = result.column("orders", "tags")
    assert (tags.type, tags.element_type) == (DataType.ARRAY, DataType.INT)
    assert float(result.value()) == pytest.approx(350.75)


async def test_presto_reads_another_catalog(presto_server: tuple[str, int]) -> None:
    ds = _datasource(presto_server, catalog="tpch", schema_name="tiny")
    result = await ingest_and_aggregate(ds, table="nation", measure="*:count")
    assert result.value() == 25


async def test_a_table_in_another_catalog_keeps_its_types(presto_server: tuple[str, int]) -> None:
    client = SlayerSQLClient(_datasource(presto_server, catalog="tpch", schema_name="tiny"))
    try:
        found = await client.reflect_columns(TableLocation(name="orders", schema_name="slayer", catalog="memory"))
    finally:
        await client.aclose()
        client.close()
    columns = {c.name: c for c in found}
    assert columns["status"].type is DataType.TEXT
    assert is_exact_numeric_db_type(columns["amount"].db_type)
    assert (columns["tags"].type, columns["tags"].element_type) == (DataType.ARRAY, DataType.INT)
