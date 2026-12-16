"""Live Databricks smoke suite against a SQL warehouse, signing in with a token and as a service principal.

Skipped without ``SLAYER_DATABRICKS_HOST`` and ``SLAYER_DATABRICKS_HTTP_PATH``; ``SLAYER_DATABRICKS_REQUIRED=1``
(set by CI when the secrets exist) turns the skip into a failure. Reads ``samples.nyctaxi.trips`` unless
``SLAYER_DATABRICKS_CATALOG`` / ``_SCHEMA`` / ``_TABLE`` name another table.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("databricks.sqlalchemy")

_ENV = {key: os.environ.get(f"SLAYER_DATABRICKS_{key.upper()}") for key in (
    "host", "http_path", "token", "client_id", "client_secret", "catalog", "schema", "table",
)}
_REQUIRED = os.environ.get("SLAYER_DATABRICKS_REQUIRED") == "1"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not (_ENV["host"] and _ENV["http_path"]) and not _REQUIRED,
        reason="SLAYER_DATABRICKS_HOST / SLAYER_DATABRICKS_HTTP_PATH not set; skipping Databricks live tests",
    ),
]

_CATALOG = _ENV["catalog"] or "samples"
_SCHEMA = _ENV["schema"] or "nyctaxi"
_TABLE = _ENV["table"] or "trips"


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


def _datasource(name: str, **sign_in: Any) -> DatasourceConfig:
    return DatasourceConfig(
        name=name, type="databricks", host=_ENV["host"], http_path=_ENV["http_path"], catalog=_CATALOG,
        schema_name=_SCHEMA, **sign_in,
    )


def _missing(what: str) -> None:
    if _REQUIRED:
        pytest.fail(f"{what} not set")
    pytest.skip(f"{what} not set")


def _sign_in(kind: str) -> dict[str, Any]:
    if kind == "token":
        if not _ENV["token"]:
            _missing("SLAYER_DATABRICKS_TOKEN")
        return {"password": _ENV["token"]}
    if not (_ENV["client_id"] and _ENV["client_secret"]):
        _missing("SLAYER_DATABRICKS_CLIENT_ID / _CLIENT_SECRET")
    return {"client_id": _ENV["client_id"], "client_secret": _ENV["client_secret"]}


@pytest.mark.parametrize("kind", ["token", "service_principal"])
async def test_databricks_runs_end_to_end(kind: str) -> None:
    ds = _datasource(f"dbx_{kind}", **_sign_in(kind))
    result = await ingest_and_aggregate(ds, table=_TABLE, metric="count({t}.*)", schema=_SCHEMA)
    assert _TABLE.lower() in result.datasets
    assert result.value() > 0


def test_a_wrong_token_fails_cleanly() -> None:
    _sign_in("token")
    assert_fails_cleanly(_datasource("dbx_wrong", password="dapi-not-a-token"), probe="SELECT 1 AS one")
