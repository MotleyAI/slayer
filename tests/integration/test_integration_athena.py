"""Live Athena smoke suite with an explicit access key pair.

Skipped without ``SLAYER_ATHENA_ACCESS_KEY_ID``, ``SLAYER_ATHENA_SECRET_ACCESS_KEY``, ``SLAYER_ATHENA_REGION``,
``SLAYER_ATHENA_S3_STAGING_DIR``, ``SLAYER_ATHENA_DATABASE`` and ``SLAYER_ATHENA_TABLE``;
``SLAYER_ATHENA_REQUIRED=1`` (set by CI when the secrets exist) turns the skip into a failure.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from tests.integration._tier2_smoke import assert_fails_cleanly, ingest_and_aggregate

pytest.importorskip("pyathena")

_KEYS = ("access_key_id", "secret_access_key", "region", "s3_staging_dir", "database", "table")
_ENV = {key: os.environ.get(f"SLAYER_ATHENA_{key.upper()}") for key in (*_KEYS, "workgroup")}
_REQUIRED = os.environ.get("SLAYER_ATHENA_REQUIRED") == "1"

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not all(_ENV[k] for k in _KEYS) and not _REQUIRED,
        reason="SLAYER_ATHENA_* not set; skipping Athena live tests",
    ),
]


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


def _datasource(name: str, **overrides: Any) -> DatasourceConfig:
    fields: dict[str, Any] = dict(
        type="athena", region=_ENV["region"], username=_ENV["access_key_id"], password=_ENV["secret_access_key"],
        s3_staging_dir=_ENV["s3_staging_dir"], workgroup=_ENV["workgroup"], schema_name=_ENV["database"],
    )
    return DatasourceConfig(name=name, **{**fields, **overrides})


async def test_athena_runs_end_to_end() -> None:
    table = _ENV["table"] or ""
    result = await ingest_and_aggregate(_datasource("athena_live"), table=table, metric="count({t}.*)",
                                        schema=_ENV["database"])
    assert table.lower() in result.datasets
    assert result.value() >= 0


def test_a_wrong_secret_fails_cleanly() -> None:
    assert_fails_cleanly(_datasource("athena_wrong", password="not-the-secret"), probe="SELECT 1 AS one")
