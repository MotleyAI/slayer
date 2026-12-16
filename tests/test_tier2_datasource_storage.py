"""The Tier-2 connection fields are additive in storage (spec: database/execution)."""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.core.models import DatasourceConfig
from slayer.storage.base import StorageBackend
from slayer.storage.migrations import CURRENT_VERSIONS
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._tier2_connect import NEW_FIELDS, make_pki

_FIXTURE = Path(__file__).parent / "fixtures" / "stored_datasource_1x_tier2.yaml"

_VERSION_BEFORE = 4
_CURRENT_VERSION = 5

_EVERY_NEW_FIELD: dict[str, Any] = {
    "catalog": "main", "http_path": "/sql/1", "client_id": "sp-id", "client_secret": "sp-secret",
    "service_name": "svc", "sid": "XE", "tls": True, "ca_certificate": make_pki(server_hosts=["h"]).ca_pem,
    "region": "eu-west-1", "s3_staging_dir": "s3://results/", "workgroup": "wg", "transport": "http",
    "auth_mechanism": "ldap", "connect_timeout": 12.5,
}


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path))
    return SQLiteStorage(db_path=str(tmp_path / "slayer.db"))


def test_the_fixture_sets_every_value_it_checks() -> None:
    assert set(_EVERY_NEW_FIELD) == set(NEW_FIELDS)


def test_the_1x_document_sets_every_new_field() -> None:
    assert set(NEW_FIELDS) <= set(yaml.safe_load(_FIXTURE.read_text()))


def test_the_datasource_version_is_current() -> None:
    assert CURRENT_VERSIONS["DatasourceConfig"] == _CURRENT_VERSION


async def test_a_datasource_round_trips(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="all_fields", type="postgres", host="h", **_EVERY_NEW_FIELD)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        await storage.save_datasource(ds)
        loaded = await storage.get_datasource("all_fields")
    assert loaded is not None
    assert {f: getattr(loaded, f) for f in NEW_FIELDS} == _EVERY_NEW_FIELD
    raw = await storage._stored_raw(kind="datasource", data_source=None, name="all_fields")
    assert raw is not None
    assert raw["version"] == _CURRENT_VERSION
    assert {f: raw[f] for f in NEW_FIELDS} == _EVERY_NEW_FIELD


async def _store_raw(storage: StorageBackend, doc: dict[str, Any]) -> None:
    """Store ``doc`` verbatim as a datasource's document, as an older SLayer wrote it."""
    await storage.save_datasource(DatasourceConfig(name=doc["name"], type="postgres", host="seed"))
    seeded = await storage._stored_raw(kind="datasource", data_source=None, name=doc["name"])
    assert seeded is not None
    assert await storage._write_raw_if_unchanged(
        kind="datasource", data_source=None, name=doc["name"], expected=seeded, data=doc,
    )


async def test_an_older_datasource_loads_unchanged(storage: StorageBackend) -> None:
    doc = {"version": _VERSION_BEFORE, "name": "old_pg", "type": "postgres", "host": "h", "port": 5432}
    await _store_raw(storage, doc)
    loaded = await storage.get_datasource("old_pg")
    assert loaded is not None
    assert {f: getattr(loaded, f) for f in NEW_FIELDS} == dict.fromkeys(NEW_FIELDS)
    assert await storage._stored_raw(kind="datasource", data_source=None, name="old_pg") == doc


async def test_a_datasource_stored_by_1x_loads_unchanged(storage: StorageBackend) -> None:
    doc = yaml.safe_load(_FIXTURE.read_text())
    await _store_raw(storage, doc)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        loaded = await storage.get_datasource(doc["name"])
    assert loaded is not None
    for field in ("type", "host", "schema_name", *NEW_FIELDS):
        assert getattr(loaded, field) == doc[field], field
    assert await storage._stored_raw(kind="datasource", data_source=None, name=doc["name"]) == doc
