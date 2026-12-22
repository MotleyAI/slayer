"""A field declares ``not_null``; it and ``enforced_not_null`` are stored, shown and kept.

Specs: models/dataset-keys › A field may declare that it holds no NULL; models/stored-format › Each Ossie construct is
stored as Ossie defines it (non-null evidence; no defaults).
"""

from __future__ import annotations

import contextlib
import json
import os
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.dataset_render import render_dataset_inspection
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import DS, STORAGES, make_storage, reopen, slayer_entry, stored_dataset

CONTACTS_DDL = "CREATE TABLE contacts (id INTEGER PRIMARY KEY, email VARCHAR, phone VARCHAR UNIQUE, city VARCHAR)"
FIELDS: list[dict[str, Any]] = [{"name": "id", "datatype": "Integer"}, {"name": "email", "not_null": True},
                                {"name": "phone"}, {"name": "city"}]


def body(**extra: Any) -> dict[str, Any]:
    """``contacts`` with ``email`` declaring ``not_null``."""
    return {"name": "contacts", "source": "contacts", "data_source": DS, "primary_key": ["id"],
            "unique_keys": [["email"], ["phone"]], "fields": [dict(f) for f in FIELDS], **extra}


@contextlib.asynccontextmanager
async def contacts_engine(tmp_path: Path, *, kind: str = "yaml") -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over a DuckDB ``contacts`` table (``email`` nullable, ``phone`` unique) and an empty ``kind`` store."""
    database = tmp_path / "live.duckdb"
    with contextlib.closing(duckdb.connect(str(database))) as con:
        con.execute(CONTACTS_DDL)
        con.execute("INSERT INTO contacts VALUES (1, 'ann@x', '1', 'Paris'), (2, 'bob@x', NULL, 'Rome')")
    ds = DatasourceConfig(name=DS, type="duckdb", database=str(database))
    async with owned_query_engine(storage=make_storage(kind, tmp_path), datasources=[ds]) as engine:
        yield engine


async def loaded(engine: SlayerQueryEngine) -> SlayerDataset:
    dataset = await engine.storage.get_dataset("contacts", data_source=DS)
    assert dataset is not None
    return dataset


def not_null_of(dataset: SlayerDataset) -> dict[str, bool]:
    return {f.name: f.not_null for f in dataset.fields}


DECLARED = {"id": False, "email": True, "phone": False, "city": False}


# --------------------------------------------------------------------------- #
# Round trips
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_the_python_model_round_trips(tmp_path: Path, kind: str) -> None:
    """Scenario: The declaration round-trips (Python model, each store)."""
    async with contacts_engine(tmp_path, kind=kind) as engine:
        await engine.storage.save_dataset(SlayerDataset.model_validate(body()))
    dataset = await reopen(kind, tmp_path).get_dataset("contacts", data_source=DS)
    assert dataset is not None
    assert not_null_of(dataset) == DECLARED


@pytest.mark.parametrize("kind", STORAGES)
async def test_rest_round_trips(tmp_path: Path, kind: str) -> None:
    """Scenario: The declaration round-trips (REST)."""
    async with contacts_engine(tmp_path, kind=kind) as engine:
        client = TestClient(create_app(storage=engine.storage))
        created = client.post("/datasets", json=body())
        assert created.status_code == 200, created.text
        got = client.get("/datasets/contacts", params={"data_source": DS})
        dataset = await loaded(engine)
    assert got.status_code == 200, got.text
    assert {f["name"]: f.get("not_null", False) for f in got.json()["fields"]} == DECLARED
    assert not_null_of(dataset) == DECLARED


@pytest.mark.parametrize("kind", STORAGES)
async def test_mcp_create_dataset_round_trips(tmp_path: Path, kind: str) -> None:
    """Scenario: The declaration round-trips (MCP ``create_dataset``)."""
    async with contacts_engine(tmp_path, kind=kind) as engine:
        spec = body()
        reply = await mcp_text(engine.storage, "create_dataset", **{k: v for k, v in spec.items() if k != "name"},
                               name="contacts")
        dataset = await engine.storage.get_dataset("contacts", data_source=DS)
    assert dataset is not None, reply
    assert not_null_of(dataset) == DECLARED, reply


@pytest.mark.parametrize("key", ["not_null", "hidden"])
async def test_mcp_edit_null_clears_a_boolean_key(tmp_path: Path, key: str) -> None:
    """``edit_dataset``'s ``null clears a key`` resets a boolean field key to its default."""
    async with contacts_engine(tmp_path) as engine:
        await engine.storage.save_dataset(SlayerDataset.model_validate(body(fields=[
            {**f, "hidden": True} if f["name"] == "email" else dict(f) for f in FIELDS])))
        reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="contacts", data_source=DS,
                               fields=[{"name": "email", key: None}])
        email = (await loaded(engine)).get_field("email")
    assert email is not None, reply
    assert getattr(email, key) is False, reply


async def test_the_cli_round_trips(tmp_path: Path) -> None:
    """Scenario: The declaration round-trips (CLI ``datasets create`` / ``show``)."""
    source = tmp_path / "contacts.yaml"
    source.write_text(yaml.safe_dump(body()), encoding="utf-8")
    env = {**os.environ, "SLAYER_STORAGE": str(tmp_path / "store")}
    created = run_cli_in_process(["datasets", "create", str(source)], env=env)
    assert created.returncode == 0, created.stderr
    shown = run_cli_in_process(["datasets", "show", "contacts"], env=env)
    assert shown.returncode == 0, shown.stderr
    data = yaml.safe_load(shown.stdout)
    assert {f["name"]: f.get("not_null", False) for f in data["fields"]} == DECLARED


def test_an_unset_declaration_reads_false() -> None:
    dataset = SlayerDataset.model_validate(body(fields=[{"name": "id"}, {"name": "email"}], unique_keys=[["email"]]))
    assert not_null_of(dataset) == {"id": False, "email": False}
    assert dataset.enforced_not_null == []


def test_not_null_must_be_a_boolean() -> None:
    data = body(fields=[{"name": "id"}, {"name": "email", "not_null": "sometimes"}])
    with pytest.raises(ValueError, match="not_null"):
        SlayerDataset.model_validate(data)


# --------------------------------------------------------------------------- #
# Re-ingestion and drift never touch it
# --------------------------------------------------------------------------- #
async def test_the_declaration_survives_reingestion_and_drift(tmp_path: Path) -> None:
    """Scenario: The declaration survives re-ingestion and drift (``email`` is nullable in the live table)."""
    async with contacts_engine(tmp_path) as engine:
        await engine.storage.save_dataset(SlayerDataset.model_validate(body()))
        ds = await engine.storage.get_datasource(DS)
        assert ds is not None
        result = await engine.ingest_idempotent(ds)
        assert not result.errors, result.errors
        entries = await engine.validate_datasets(data_source=DS)
        applied = await engine.apply_drift_deletes(entries)
        dataset = await loaded(engine)
    assert not applied.errors, applied.errors
    assert not [e for e in entries if "not_null" in json.dumps(e.model_dump(mode="json"))], entries
    assert dataset.get_field("email") is not None
    assert not_null_of(dataset)["email"] is True


# --------------------------------------------------------------------------- #
# Inspect
# --------------------------------------------------------------------------- #
def _evidenced() -> SlayerDataset:
    return SlayerDataset.model_validate(body(enforced_not_null=["phone"]))


def _line_of(markdown: str, field: str) -> str:
    [line] = [ln for ln in markdown.splitlines() if ln.startswith(f"| {field} |")]
    return line


async def test_inspect_shows_the_evidence(tmp_path: Path) -> None:
    """Scenario: Inspect shows the evidence."""
    async with contacts_engine(tmp_path) as engine:
        dataset = _evidenced()
        await engine.storage.save_dataset(dataset)
        markdown = await render_dataset_inspection(dataset=dataset, storage=engine.storage, engine=None,
                                                   format="markdown")
        payload = json.loads(await render_dataset_inspection(dataset=dataset, storage=engine.storage, engine=None,
                                                             format="json"))
    email, phone, city = (_line_of(markdown, f) for f in ("email", "phone", "city"))
    assert "non-null" in email, email
    assert "declared" in email, email
    assert "non-null" in phone, phone
    assert "enforced" in phone, phone
    assert "non-null" not in city, city
    fields = {f["name"]: f for f in payload["fields"]}
    assert (fields["email"].get("non_null"), fields["phone"].get("non_null"), fields["city"].get("non_null")) == (
        "declared", "enforced", None)


# --------------------------------------------------------------------------- #
# Stored format
# --------------------------------------------------------------------------- #
def _field_entry(kind: str, base: Path, field: str) -> dict[str, Any]:
    [hit] = [f for f in stored_dataset(kind, base, "contacts")["fields"] if f["name"] == field]
    return slayer_entry(hit) or {}


@pytest.mark.parametrize("kind", STORAGES)
async def test_non_null_evidence_is_stored_in_the_slayer_entries(tmp_path: Path, kind: str) -> None:
    """Scenario: Non-null evidence is stored in the SLAYER entries."""
    async with contacts_engine(tmp_path, kind=kind) as engine:
        await engine.storage.save_dataset(_evidenced())
    dataset_entry = slayer_entry(stored_dataset(kind, tmp_path, "contacts")) or {}
    email_entry = _field_entry(kind, tmp_path, "email")
    assert email_entry.get("field", {}).get("not_null") is True, email_entry
    assert email_entry.get("version") == 4, email_entry
    assert dataset_entry.get("enforced_not_null") == ["phone"], dataset_entry
    assert dataset_entry.get("version") == 4, dataset_entry
    assert "not_null" not in json.dumps(_field_entry(kind, tmp_path, "city"))
    dataset = await reopen(kind, tmp_path).get_dataset("contacts", data_source=DS)
    assert dataset is not None
    assert not_null_of(dataset) == DECLARED
    assert dataset.enforced_not_null == ["phone"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dataset_without_evidence_stores_none(tmp_path: Path, kind: str) -> None:
    """Scenario: A payload holds no defaults (an explicit ``not_null: false`` and no ``enforced_not_null``)."""
    fields = [{**f, "not_null": False} for f in FIELDS]
    async with contacts_engine(tmp_path, kind=kind) as engine:
        await engine.storage.save_dataset(SlayerDataset.model_validate(body(fields=fields)))
    stored = stored_dataset(kind, tmp_path, "contacts")
    text = json.dumps(stored)
    assert "not_null" not in text, text
    dataset = await reopen(kind, tmp_path).get_dataset("contacts", data_source=DS)
    assert dataset is not None
    assert set(not_null_of(dataset).values()) == {False}
    assert dataset.enforced_not_null == []
