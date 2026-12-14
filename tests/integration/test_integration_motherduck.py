"""Live MotherDuck smoke suite over the Postgres endpoint.

Skipped without ``SLAYER_MOTHERDUCK_TOKEN``, ``SLAYER_MOTHERDUCK_REGION`` and ``SLAYER_MOTHERDUCK_DATABASE``;
``SLAYER_MOTHERDUCK_REQUIRED=1`` (set by CI when the secret exists) turns the skip into a failure. The database
holds schema ``shop``: ``customers`` (3 rows) and ``orders`` (3 rows, a foreign key to ``customers``).
"""

from __future__ import annotations

import os
import socket
import time
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pytest
import sqlalchemy.exc
from sqlalchemy.engine.url import URL

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import AuthenticationRefused, SqlClientError, StatementTimedOut
from tests.integration._json_cells import check_json_cells
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("psycopg")

_KEYS = ("token", "region", "database")
_ENV = {key: os.environ.get(f"SLAYER_MOTHERDUCK_{key.upper()}") for key in _KEYS}
_REQUIRED = os.environ.get("SLAYER_MOTHERDUCK_REQUIRED") == "1"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not all(_ENV[k] for k in _KEYS) and not _REQUIRED,
        reason="SLAYER_MOTHERDUCK_* not set; skipping MotherDuck live tests",
    ),
]

_SCHEMA = "shop"
#: Ran for over 20 seconds on the endpoint.
_LONG = "SELECT count(*) AS n FROM range(4000000000) t WHERE hash(t.range) > 5"
_UNCREATED = "slayer_read_only_probe"


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


def _datasource(name: str, **overrides: Any) -> DatasourceConfig:
    fields: dict[str, Any] = dict(
        type="motherduck", region=_ENV["region"], password=_ENV["token"], database=_ENV["database"],
        schema_name=_SCHEMA,
    )
    return DatasourceConfig(name=name, **{**fields, **overrides})


def _host() -> str:
    return f"pg.{_ENV['region']}-aws.motherduck.com"


async def test_motherduck_runs_end_to_end() -> None:
    result = await ingest_and_aggregate(
        _datasource("md_live"), table="orders", more_tables=["customers"], metric="sum({t}.amount)", schema=_SCHEMA,
    )
    assert {"orders", "customers"} <= set(result.datasets)
    assert result.field("orders", "id").datatype is DataType.INTEGER
    assert result.field("orders", "amount").datatype is DataType.DECIMAL
    assert result.field("orders", "amount").description == "Order amount"
    assert result.field("orders", "placed_at").datatype is DataType.DATETIME
    assert result.field("orders", "tags").datatype is DataType.ARRAY
    assert result.field("customers", "name").datatype is DataType.STRING
    (relationship,) = result.datasets["orders"].relationships
    assert relationship.to.lower().endswith("customers")
    assert (relationship.from_columns, relationship.to_columns) == (["customer_id"], ["id"])
    assert Decimal(str(result.value())) == Decimal("35.75")


def test_a_create_table_is_refused_and_creates_nothing() -> None:
    ds = _datasource("md_read_only")
    engine = engine_factory.get_engine(ds)
    with engine.connect() as conn:
        with pytest.raises(sqlalchemy.exc.DBAPIError, match="read-only"):
            conn.exec_driver_sql(f"CREATE TABLE {_SCHEMA}.{_UNCREATED} (i INTEGER)")
    client = SlayerSQLClient(ds)
    found = client.execute_sync(f"SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = '{_UNCREATED}'")
    assert found.rows == [{"n": 0}]
    assert client.execute_sync("SELECT count(*) AS n FROM orders").rows == [{"n": 3}]


def test_a_one_second_timeout_stops_a_long_statement() -> None:
    client = SlayerSQLClient(_datasource("md_timeout"))
    started = time.monotonic()
    with pytest.raises(StatementTimedOut) as raised:
        client.execute_sync(_LONG, timeout_seconds=1)
    assert time.monotonic() - started < 10
    assert "md_timeout" in str(raised.value)
    assert client.execute_sync("SELECT count(*) AS n FROM customers").rows == [{"n": 3}]


def _rejected_token() -> str:
    """The live token with its signature changed: well-formed, and not one the server accepts."""
    token = _ENV["token"] or ""
    return token[:-4] + ("AAAA" if not token.endswith("AAAA") else "BBBB")


@pytest.mark.parametrize("kind", ["not-a-token", "rejected-token"])
def test_a_wrong_token_fails_cleanly(kind: str) -> None:
    wrong = _rejected_token() if kind == "rejected-token" else kind
    error = assert_fails_cleanly(_datasource("md_wrong", password=wrong), probe="SELECT 1 AS one")
    assert isinstance(error, AuthenticationRefused)
    assert wrong not in str(error)


def test_the_endpoint_named_by_ip_fails_certificate_verification() -> None:
    url = URL.create(
        "postgresql+psycopg", username="postgres", password=_ENV["token"], host=socket.gethostbyname(_host()),
        port=5432, database=_ENV["database"], query={"sslmode": "verify-full"},
    ).render_as_string(hide_password=False)
    ds = DatasourceConfig(name="md_by_ip", type="motherduck", connection_string=url, connect_timeout=5)
    client = SlayerSQLClient(ds)
    try:
        with pytest.raises(SqlClientError) as raised:
            client.execute_sync("SELECT 1 AS one")
    finally:
        client.close()
    assert "certificate" in str(raised.value).lower()
    assert (_ENV["token"] or "") not in str(raised.value)


def test_json_column_cells_are_the_endpoints_json_text() -> None:
    check_json_cells(
        _datasource("md_json"),
        "SELECT '{\"a\":1}'::JSON AS o, 'null'::JSON AS jn, NULL::JSON AS sn",
    )
