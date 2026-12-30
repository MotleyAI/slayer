"""Stored datasources keep their ``${NAME}`` references (spec: storage/datasource-references)."""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import SlayerError, UnresolvedEnvironmentVariableError
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage

_NAME = "secret_ds"
_SECRET = "pw-value-7f3a91"
_OTHER_SECRET = "other-pw-value-c41e"


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture(params=["yaml", "sqlite"])
def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    if request.param == "yaml":
        return YAMLStorage(base_dir=str(tmp_path))
    return SQLiteStorage(db_path=str(tmp_path / "slayer.db"))


@pytest.fixture
def pw_set(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PW", _SECRET)
    monkeypatch.setenv("OTHER_PW", _OTHER_SECRET)


def _referenced(**overrides: Any) -> DatasourceConfig:
    fields: dict[str, Any] = {"type": "postgres", "host": "db.example", "database": "shop", "username": "u",
                              "password": "${PW}"}
    return DatasourceConfig(name=_NAME, **{**fields, **overrides})


async def _raw(storage: StorageBackend, name: str = _NAME) -> dict[str, Any]:
    """The stored document as written, bypassing ``get_datasource``."""
    return (await storage._raw_datasource_dicts())[name]  # pyright: ignore[reportAttributeAccessIssue]


def _on_disk(root: Path) -> bytes:
    """Every byte stored under the storage directory."""
    return b"".join(p.read_bytes() for p in sorted(root.rglob("*")) if p.is_file())


def _names_field(message: str, field: str) -> bool:
    """``field`` appears as a word, not as pydantic's ``type=`` / ``input_type`` tokens."""
    return re.search(rf"(?<![\w=]){field}(?![\w=])", message) is not None


# ---------------------------------------------------------------------------
# A stored datasource is handed out as stored
# ---------------------------------------------------------------------------


async def test_a_reference_survives_the_read(storage: StorageBackend, pw_set: None) -> None:
    await storage.save_datasource(_referenced())
    read = await storage.get_datasource(_NAME)
    assert read is not None
    assert read.password == "${PW}"


async def test_an_unset_variable_does_not_fail_the_read(
    storage: StorageBackend, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("UNSET_HOST", raising=False)
    await storage.save_datasource(_referenced(host="${UNSET_HOST}", password=None))
    read = await storage.get_datasource(_NAME)
    assert read is not None
    assert read.host == "${UNSET_HOST}"


# ---------------------------------------------------------------------------
# Saving stores every value as given
# ---------------------------------------------------------------------------


async def test_a_description_edit_keeps_the_password_reference(
    storage: StorageBackend, pw_set: None, tmp_path: Path,
) -> None:
    await storage.save_datasource(_referenced())
    read = await storage.get_datasource(_NAME)
    assert read is not None
    read.description = "Orders and customers."
    await storage.save_datasource(read)
    raw = await _raw(storage)
    assert raw["description"] == "Orders and customers."
    assert raw["password"] == "${PW}"
    assert _SECRET.encode() not in _on_disk(tmp_path)


async def test_a_new_password_is_saved(storage: StorageBackend, pw_set: None, tmp_path: Path) -> None:
    await storage.save_datasource(_referenced())
    read = await storage.get_datasource(_NAME)
    assert read is not None
    read.password = "new-secret"
    await storage.save_datasource(read)
    assert (await _raw(storage))["password"] == "new-secret"
    assert _SECRET.encode() not in _on_disk(tmp_path)


async def test_another_reference_is_saved(storage: StorageBackend, pw_set: None, tmp_path: Path) -> None:
    await storage.save_datasource(_referenced())
    read = await storage.get_datasource(_NAME)
    assert read is not None
    read.password = "${OTHER_PW}"
    await storage.save_datasource(read)
    assert (await _raw(storage))["password"] == "${OTHER_PW}"
    on_disk = _on_disk(tmp_path)
    assert _SECRET.encode() not in on_disk
    assert _OTHER_SECRET.encode() not in on_disk


# ---------------------------------------------------------------------------
# A resolved copy is refused on save
# ---------------------------------------------------------------------------


def _resolved(handout: DatasourceConfig) -> DatasourceConfig:
    return handout.resolve_env_vars()


def _resolved_copy(handout: DatasourceConfig) -> DatasourceConfig:
    return handout.resolve_env_vars().model_copy(update={"description": "Edited."})


def _resolved_assigned(handout: DatasourceConfig) -> DatasourceConfig:
    resolved = handout.resolve_env_vars()
    resolved.description = "Edited."
    return resolved


async def _assert_refused(storage: StorageBackend, *, ds: DatasourceConfig, tmp_path: Path) -> None:
    before = await _raw(storage)
    with pytest.raises(SlayerError) as raised:
        await storage.save_datasource(ds)
    assert type(raised.value) is not SlayerError  # a typed subclass
    message = str(raised.value)
    assert _NAME in message
    assert "stored" in message.lower()
    assert await _raw(storage) == before
    assert _SECRET.encode() not in _on_disk(tmp_path)


async def test_a_clients_datasource_is_refused(storage: StorageBackend, pw_set: None, tmp_path: Path) -> None:
    await storage.save_datasource(_referenced())
    handout = await storage.get_datasource(_NAME)
    assert handout is not None
    client = SlayerSQLClient(datasource=handout)
    try:
        await _assert_refused(storage, ds=client.datasource, tmp_path=tmp_path)
    finally:
        client.close()


async def test_a_clients_datasource_edited_is_refused(
    storage: StorageBackend, pw_set: None, tmp_path: Path,
) -> None:
    await storage.save_datasource(_referenced())
    handout = await storage.get_datasource(_NAME)
    assert handout is not None
    client = SlayerSQLClient(datasource=handout)
    try:
        copied = client.datasource.model_copy(update={"description": "Edited."})
        await _assert_refused(storage, ds=copied, tmp_path=tmp_path)
        client.datasource.description = "Edited."
        await _assert_refused(storage, ds=client.datasource, tmp_path=tmp_path)
    finally:
        client.close()


@pytest.mark.parametrize("make", [_resolved, _resolved_copy, _resolved_assigned], ids=["as-is", "copy", "assigned"])
async def test_an_edited_copy_is_refused(
    storage: StorageBackend, pw_set: None, tmp_path: Path, make: Callable[[DatasourceConfig], DatasourceConfig],
) -> None:
    await storage.save_datasource(_referenced())
    handout = await storage.get_datasource(_NAME)
    assert handout is not None
    await _assert_refused(storage, ds=make(handout), tmp_path=tmp_path)


def test_a_variable_holding_a_reference_is_unresolved(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PW", "${INNER_PW}")
    monkeypatch.delenv("INNER_PW", raising=False)
    ds = _referenced()
    with pytest.raises(UnresolvedEnvironmentVariableError) as raised:
        ds.resolve_env_vars()
    assert raised.value.variables == ["INNER_PW"]


async def test_nothing_substituted(storage: StorageBackend) -> None:
    ds = _referenced(password="literal-pw")
    await storage.save_datasource(ds.resolve_env_vars())
    raw = await _raw(storage)
    assert raw["password"] == "literal-pw"
    assert raw["host"] == "db.example"


async def test_an_edited_handout_is_not_a_resolved_copy(
    storage: StorageBackend, pw_set: None, tmp_path: Path,
) -> None:
    await storage.save_datasource(_referenced())
    handout = await storage.get_datasource(_NAME)
    assert handout is not None
    handout.description = "Edited."
    await storage.save_datasource(handout)
    await storage.save_datasource(handout.model_copy(update={"description": "Edited again."}))
    raw = await _raw(storage)
    assert raw["description"] == "Edited again."
    assert raw["password"] == "${PW}"
    assert _SECRET.encode() not in _on_disk(tmp_path)


# ---------------------------------------------------------------------------
# A datasource's name and type refuse references
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("field", "value"), [("name", "${DS_NAME}"), ("type", "${DB_TYPE}")])
def test_construction_refuses_a_reference(field: str, value: str) -> None:
    fields: dict[str, Any] = {"name": "pg", "type": "postgres", field: value}
    with pytest.raises(ValueError) as raised:
        DatasourceConfig(**fields)
    assert _names_field(str(raised.value), field)


@pytest.mark.parametrize(("field", "value"), [("name", "${DS_NAME}"), ("type", "${DB_TYPE}")])
def test_assignment_refuses_a_reference(field: str, value: str) -> None:
    ds = DatasourceConfig(name="pg", type="postgres")
    with pytest.raises(ValueError) as raised:
        setattr(ds, field, value)
    assert _names_field(str(raised.value), field)
    assert (ds.name, ds.type) == ("pg", "postgres")


async def test_a_referenced_type_is_refused(storage: StorageBackend, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DB_TYPE", "postgres")
    with pytest.raises(ValueError) as raised:
        DatasourceConfig(name="pg", type="${DB_TYPE}", host="h", database="d")
    assert _names_field(str(raised.value), "type")
    assert await storage.list_datasources() == []


@pytest.mark.parametrize(("field", "value", "env"), [
    ("name", "${DS_NAME}", {"DS_NAME": "pg"}),
    ("type", "${DB_TYPE}", {"DB_TYPE": "postgres"}),
])
async def test_a_stored_referenced_name_or_type_fails_to_load(
    storage: StorageBackend, monkeypatch: pytest.MonkeyPatch, field: str, value: str, env: dict[str, str],
) -> None:
    for var, set_to in env.items():
        monkeypatch.setenv(var, set_to)
    await storage.save_datasource(DatasourceConfig(name="pg", type="postgres", host="h", database="d"))
    raw = await _raw(storage, "pg")
    await storage._write_raw_datasource_dict(  # pyright: ignore[reportAttributeAccessIssue]
        name="pg", data={**raw, field: value})
    with pytest.raises(ValueError) as raised:
        await storage.get_datasource("pg")
    message = str(raised.value)
    assert "invalid config" in message
    assert _names_field(message, field)
