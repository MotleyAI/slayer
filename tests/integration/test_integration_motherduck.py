"""The DuckDB family's checks on MotherDuck, over the Postgres endpoint, in a database of the run's own; plus what
only MotherDuck has (spec: database/execution).

Skipped without ``SLAYER_MOTHERDUCK_TOKEN``, ``SLAYER_MOTHERDUCK_REGION`` and ``SLAYER_MOTHERDUCK_DATABASE`` (the
database the run's own is created from); ``SLAYER_MOTHERDUCK_REQUIRED=1`` turns the skip into a failure.
"""

from __future__ import annotations

import re
import socket
import time
from collections.abc import Generator, Iterator, Sequence
from pathlib import Path
from typing import Any

import psycopg
import pytest
import sqlalchemy.exc
from sqlalchemy.engine.url import URL

from slayer.async_utils import run_sync
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import AuthenticationRefused, SqlClientError, StatementTimedOut
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._duckdb_family import MotherDuckFamily, fresh_namespace, host, motherduck_family
from tests._duckdb_family_checks import family_tests
from tests.integration._one_request import MARKERS, PATHS, run_three
from tests.integration._tier2_smoke import assert_fails_cleanly
from tests.integration._conditioned_suite import (
    check_boundary,
    check_parity,
    check_points,
    check_query_backed_hop,
    check_tiers,
    server_statements as conditioned_statements,
    suite_datasets as conditioned_datasets,
)
from tests._to_many_restrictions import (
    SCENARIOS as TO_MANY_SCENARIOS,
    run_scenario,
    server_statements as to_many_statements,
    suite_datasets as to_many_datasets,
)

pytestmark = pytest.mark.integration

#: Ran for over 20 seconds on the endpoint.
_LONG = "SELECT count(*) AS n FROM range(4000000000) t WHERE hash(t.range) > 5"
_UNCREATED = "slayer_read_only_probe"
_QUERY = re.compile(r'\tQuery\t "(.*)"$')


@pytest.fixture(scope="module")
def family() -> Generator[MotherDuckFamily]:
    with motherduck_family() as provider:
        yield provider


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


globals().update(family_tests(__name__))


# --------------------------------------------------------------------------- #
# Only on MotherDuck
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def shop(family: MotherDuckFamily) -> DatasourceConfig:
    namespace = fresh_namespace("md_only")
    family.run(namespace, ["CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR)",
                           "INSERT INTO customers VALUES (1, 'a'), (2, 'b'), (3, 'c')"])
    return family.datasource(namespace, name="md_live")


def test_a_create_table_is_refused_and_creates_nothing(shop: DatasourceConfig) -> None:
    engine = engine_factory.get_engine(shop)
    with engine.connect() as conn:
        with pytest.raises(sqlalchemy.exc.DBAPIError, match="read-only"):
            conn.exec_driver_sql(f"CREATE TABLE {_UNCREATED} (i INTEGER)")
    client = SlayerSQLClient(shop)
    found = client.execute_sync(f"SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = '{_UNCREATED}'")
    assert found.rows == [{"n": 0}]
    assert client.execute_sync("SELECT count(*) AS n FROM customers").rows == [{"n": 3}]


def test_a_one_second_timeout_stops_a_long_statement(shop: DatasourceConfig) -> None:
    client = SlayerSQLClient(shop.model_copy(update={"name": "md_timeout"}))
    started = time.monotonic()
    with pytest.raises(StatementTimedOut) as raised:
        client.execute_sync(_LONG, timeout_seconds=1)
    assert time.monotonic() - started < 10
    assert "md_timeout" in str(raised.value)
    assert client.execute_sync("SELECT count(*) AS n FROM customers").rows == [{"n": 3}]


def _rejected_token(token: str) -> str:
    """``token`` with its signature changed: well-formed, and not one the server accepts."""
    return token[:-4] + ("AAAA" if not token.endswith("AAAA") else "BBBB")


@pytest.mark.parametrize("kind", ["not-a-token", "rejected-token"])
def test_a_wrong_token_fails_cleanly(family: MotherDuckFamily, shop: DatasourceConfig, kind: str) -> None:
    wrong = _rejected_token(family.token) if kind == "rejected-token" else kind
    error = assert_fails_cleanly(shop.model_copy(update={"name": "md_wrong", "password": wrong}),
                                 probe="SELECT 1 AS one")
    assert isinstance(error, AuthenticationRefused)
    assert wrong not in str(error)


def test_the_endpoint_named_by_ip_fails_certificate_verification(family: MotherDuckFamily) -> None:
    url = URL.create(
        "postgresql+psycopg", username="postgres", password=family.token,
        host=socket.gethostbyname(host(family.region)), port=5432, database=family.database,
        query={"sslmode": "verify-full"},
    ).render_as_string(hide_password=False)
    client = SlayerSQLClient(DatasourceConfig(name="md_by_ip", type="motherduck", connection_string=url,
                                              connect_timeout=5))
    try:
        with pytest.raises(SqlClientError) as raised:
            client.execute_sync("SELECT 1 AS one")
    finally:
        client.close()
    assert "certificate" in str(raised.value).lower()
    assert family.token not in str(raised.value)


def _traced_requests(monkeypatch: pytest.MonkeyPatch, trace: Path) -> Any:
    """Trace the wire of every psycopg connection opened from now on into ``trace``."""
    sink = trace.open("wb")
    real = psycopg.connect

    def traced(*args: Any, **kwargs: Any) -> psycopg.Connection:
        connection = real(*args, **kwargs)
        connection.pgconn.trace(sink.fileno())
        return connection

    monkeypatch.setattr(psycopg, "connect", traced)
    return sink


def _queries(trace: Path) -> list[str]:
    lines = trace.read_bytes().decode(errors="replace").splitlines()
    return [m.group(1) for line in lines if (m := _QUERY.search(line))]


def assert_one_read_only_request_each(requests: Sequence[str]) -> None:
    """Each marker's statement is exactly ``BEGIN READ ONLY``, the statement and ``ROLLBACK``."""
    assert [sum(marker in r for r in requests) for marker in MARKERS] == [1] * len(MARKERS), list(requests)
    found = [next((i for i, r in enumerate(requests) if marker in r), None) for marker in MARKERS]
    for index in found:
        assert index is not None
        assert list(requests[index - 1:index + 2]) == ["BEGIN READ ONLY", requests[index], "ROLLBACK"], requests
    for before, after in zip(found, found[1:]):
        assert before is not None
        assert after is not None
        assert after - before == 3, requests


@pytest.mark.parametrize("path", PATHS)
def test_each_statement_is_one_read_only_request(shop: DatasourceConfig, monkeypatch: pytest.MonkeyPatch,
                                                 tmp_path: Path, path: str) -> None:
    """Spec: database/execution › each statement runs in a transaction that begins read-only (one request each)."""
    trace = tmp_path / "wire.trace"
    sink = _traced_requests(monkeypatch, trace)
    try:
        run_three(SlayerSQLClient(shop), path=path, sql=lambda marker: f"SELECT '{marker}' AS m")
    finally:
        sink.close()
    assert_one_read_only_request_each(_queries(trace))


def test_a_repeated_marked_statement_fails_the_one_request_check() -> None:
    once = [r for marker in MARKERS for r in ("BEGIN READ ONLY", f"SELECT '{marker}' AS m", "ROLLBACK")]
    assert_one_read_only_request_each(once)
    with pytest.raises(AssertionError):
        assert_one_read_only_request_each([*once, *once[-3:]])


# --------------------------------------------------------------------------- #
# Conditioned relationships (spec: sql/conditioned-joins › Every Tier 1 database returns the same rows, › The
# boundary instant, › Parity)
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def md_conditioned(family: MotherDuckFamily, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
    namespace = fresh_namespace("md_pit")
    family.run(namespace, conditioned_statements("motherduck"))
    ds = family.datasource(namespace, name="md_pit")
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("md_conditioned")))
    run_sync(storage.save_datasource(ds))
    for model in conditioned_datasets(data_source=ds.name):
        run_sync(storage.save_dataset(model))
    return storage


async def test_conditioned_tiers(md_conditioned: YAMLStorage) -> None:
    await check_tiers(SlayerQueryEngine(storage=md_conditioned))


async def test_a_joined_alias_hop_into_a_query_backed_dataset(md_conditioned: YAMLStorage) -> None:
    await check_query_backed_hop(SlayerQueryEngine(storage=md_conditioned))


async def test_conditioned_boundary_instant(md_conditioned: YAMLStorage) -> None:
    await check_boundary(SlayerQueryEngine(storage=md_conditioned))


async def test_conditioned_points(md_conditioned: YAMLStorage) -> None:
    await check_points(SlayerQueryEngine(storage=md_conditioned))


async def test_conditioned_native_and_generic_as_of_parity(md_conditioned: YAMLStorage) -> None:
    await check_parity(SlayerQueryEngine(storage=md_conditioned), read="duckdb")

# ---------------------------------------------------------------------------
# A restriction across a to-many relationship (spec: sql/statement-assembly › A restriction across a to-many
# relationship runs on every database)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def md_to_many(family: MotherDuckFamily, tmp_path_factory: pytest.TempPathFactory) -> YAMLStorage:
    family.run("md_tm", to_many_statements("motherduck"))
    ds = family.datasource("md_tm", name="md_tm")
    storage = YAMLStorage(base_dir=str(tmp_path_factory.mktemp("md_to_many")))
    run_sync(storage.save_datasource(ds))
    for model in to_many_datasets(data_source=ds.name):
        run_sync(storage.save_dataset(model))
    return storage


@pytest.mark.parametrize("name", sorted(TO_MANY_SCENARIOS))
async def test_a_restriction_across_a_to_many_relationship(md_to_many: YAMLStorage, name: str) -> None:
    await run_scenario(SlayerQueryEngine(storage=md_to_many), name)
