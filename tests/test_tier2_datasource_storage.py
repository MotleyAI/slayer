"""The Tier-2 connection fields are additive in storage (spec: sql/execution)."""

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

_VERSION_BEFORE = 2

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


async def _stored(storage: StorageBackend, name: str) -> dict[str, Any] | None:
    return (await storage._raw_datasource_dicts()).get(name)


def _fixture_doc() -> dict[str, Any]:
    return yaml.safe_load(_FIXTURE.read_text())


def test_the_fixture_sets_every_value_it_checks() -> None:
    assert set(_EVERY_NEW_FIELD) == set(NEW_FIELDS)


def test_the_1x_document_sets_every_new_field() -> None:
    assert set(NEW_FIELDS) <= set(_fixture_doc())


def test_the_datasource_version_is_unchanged() -> None:
    assert CURRENT_VERSIONS["DatasourceConfig"] == _VERSION_BEFORE


async def test_a_datasource_round_trips(storage: StorageBackend) -> None:
    ds = DatasourceConfig(name="all_fields", type="postgres", host="h", **_EVERY_NEW_FIELD)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        await storage.save_datasource(ds)
        loaded = await storage.get_datasource("all_fields")
    assert loaded is not None
    assert {f: getattr(loaded, f) for f in NEW_FIELDS} == _EVERY_NEW_FIELD
    raw = await _stored(storage, "all_fields")
    assert raw is not None
    assert raw["version"] == _VERSION_BEFORE
    assert {f: raw[f] for f in NEW_FIELDS} == _EVERY_NEW_FIELD


async def test_the_stored_document_is_the_one_main_loads(storage: StorageBackend) -> None:
    doc = _fixture_doc()
    ds = DatasourceConfig.model_validate({k: v for k, v in doc.items() if k != "version"})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        await storage.save_datasource(ds)
    assert await _stored(storage, doc["name"]) == doc


async def _store_raw(storage: StorageBackend, doc: dict[str, Any]) -> None:
    """Store ``doc`` verbatim as a datasource's document, as an older SLayer wrote it."""
    await storage.save_datasource(DatasourceConfig(name=doc["name"], type="postgres", host="seed"))
    await storage._write_raw_datasource_dict(name=doc["name"], data=doc)


async def test_an_older_datasource_loads_unchanged(storage: StorageBackend) -> None:
    doc = {"version": _VERSION_BEFORE, "name": "old_pg", "type": "postgres", "host": "h", "port": 5432}
    await _store_raw(storage, doc)
    loaded = await storage.get_datasource("old_pg")
    assert loaded is not None
    assert {f: getattr(loaded, f) for f in NEW_FIELDS} == dict.fromkeys(NEW_FIELDS)
    assert await _stored(storage, "old_pg") == doc


async def test_a_datasource_stored_by_1x_loads_unchanged(storage: StorageBackend) -> None:
    doc = _fixture_doc()
    await _store_raw(storage, doc)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        loaded = await storage.get_datasource(doc["name"])
    assert loaded is not None
    for field in ("type", "host", "schema_name", *NEW_FIELDS):
        assert getattr(loaded, field) == doc[field], field
    assert await _stored(storage, doc["name"]) == doc
