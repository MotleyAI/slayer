"""A datasource read back (its ``${VAR}`` resolved) and saved again keeps ``${VAR}`` on disk: an edit_datasource call
once wrote the plain password into ``datasources/*.yaml``."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.models import DatasourceConfig
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage

_URL = "postgresql://slayer_ro:${SLAYER_TEST_DB_PASSWORD}@db.internal:5432/analytics"


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path):
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path / "store"))
    return SQLiteStorage(db_path=str(tmp_path / "store.db"))


async def test_a_resolved_copy_saves_the_variable(storage, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("SLAYER_TEST_DB_PASSWORD", "s3cret-pw")
    await storage.save_datasource(DatasourceConfig(name="wh", type="postgres", connection_string=_URL,
                                                   password="${SLAYER_TEST_DB_PASSWORD}"))
    resolved = await storage.get_datasource("wh")
    assert resolved is not None and "s3cret-pw" in (resolved.connection_string or "")
    await storage.save_datasource(resolved.model_copy(update={"description": "edited"}))
    raw = await storage._stored_raw(kind="datasource", data_source=None, name="wh")
    assert raw["connection_string"] == _URL
    assert raw["password"] == "${SLAYER_TEST_DB_PASSWORD}"
    assert raw["description"] == "edited"
    assert not [p for p in tmp_path.rglob("*") if p.is_file() and b"s3cret-pw" in p.read_bytes()]


async def test_a_new_literal_value_is_saved(storage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_TEST_DB_PASSWORD", "s3cret-pw")
    await storage.save_datasource(DatasourceConfig(name="wh", type="postgres", connection_string=_URL))
    other = "postgresql://slayer_ro:other@db.internal:5432/analytics"
    await storage.save_datasource(DatasourceConfig(name="wh", type="postgres", connection_string=other))
    raw = await storage._stored_raw(kind="datasource", data_source=None, name="wh")
    assert raw["connection_string"] == other
