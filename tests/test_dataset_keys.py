"""A dataset's keys are lists of field names, composite ones included, checked at save.

Spec: models/dataset-keys › A dataset declares its keys as lists of field names.
"""

from __future__ import annotations

import asyncio
import warnings
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.errors import SlayerError, SpellingConflictError, UnknownKeyError
from slayer.core.models import SlayerDataset
from slayer.core.warnings import SlayerWarning
from tests._deprecated_input_helpers import errors_in
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import DS, STORAGES, reopen, store_with_datasource, stored_dataset

COMPOSITE_PK = ["order_id", "line_no"]
COMPOSITE_UNIQUE = [["email"], ["first_name", "last_name"]]


def body(*fields: str, **keys: Any) -> dict[str, Any]:
    """Fresh dataset ``lines`` of ``DS`` over table ``lines`` with ``fields`` and dataset-level ``keys``."""
    return {"name": "lines", "data_source": DS, "source": "lines", "fields": [{"name": f} for f in fields], **keys}


def key_refusal(exc: BaseException) -> str:
    """The text of the typed key errors in ``exc`` (an unknown or conflicting key is no key check)."""
    typed = [e for e in errors_in(exc) if isinstance(e, SlayerError)
             and not isinstance(e, (UnknownKeyError, SpellingConflictError))]
    assert typed, f"no typed key error in {exc!r}"
    return " ".join(str(e) for e in typed)


def names_key(payload: Any, key: list[str]) -> bool:
    """Does the structured ``payload`` hold ``key``'s members as one list (in any order)?"""
    if isinstance(payload, list):
        if all(isinstance(x, str) for x in payload) and sorted(payload) == sorted(key) and payload:
            return True
        return any(names_key(x, key) for x in payload)
    if isinstance(payload, dict):
        return any(names_key(v, key) for v in payload.values())
    return False


# --------------------------------------------------------------------------- #
# Composite keys are declared
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_composite_keys_are_declared(tmp_path: Path, kind: str) -> None:
    """Scenario: Composite keys are declared."""
    dataset = SlayerDataset.model_validate(body("order_id", "line_no", "email", "first_name", "last_name",
                                                primary_key=COMPOSITE_PK, unique_keys=COMPOSITE_UNIQUE))
    assert (dataset.primary_key, dataset.unique_keys) == (COMPOSITE_PK, COMPOSITE_UNIQUE)
    storage = await store_with_datasource(kind, tmp_path)
    async with owned_query_engine(storage=storage) as engine:
        await engine.save_dataset(dataset)
    loaded = await reopen(kind, tmp_path).get_dataset("lines", data_source=DS)
    assert loaded is not None
    assert (loaded.primary_key, loaded.unique_keys) == (COMPOSITE_PK, COMPOSITE_UNIQUE)
    stored = stored_dataset(kind, tmp_path, "lines")
    assert (stored["primary_key"], stored["unique_keys"]) == (COMPOSITE_PK, COMPOSITE_UNIQUE)


# --------------------------------------------------------------------------- #
# Refusals
# --------------------------------------------------------------------------- #
MISSING = body("id", "email", unique_keys=[["email", "phone"]])
REPEATED = body("id", "email", primary_key=["email", "EMAIL"])


def test_a_key_naming_no_field_is_refused() -> None:
    """Scenario: A key naming no field is refused."""
    with pytest.raises(ValueError) as caught:
        SlayerDataset.model_validate(MISSING)
    text = key_refusal(caught.value)
    assert "phone" in text
    assert "email" in text


def test_a_primary_key_naming_no_field_is_refused() -> None:
    raw = body("id", "email", primary_key=["id", "phone"])
    with pytest.raises(ValueError) as caught:
        SlayerDataset.model_validate(raw)
    assert "phone" in key_refusal(caught.value)


def test_a_field_named_twice_is_refused() -> None:
    """Scenario: A field named twice is refused."""
    with pytest.raises(ValueError) as caught:
        SlayerDataset.model_validate(REPEATED)
    text = key_refusal(caught.value)
    assert "email" in text.lower()
    assert "primary" in text.lower()


def test_an_empty_key_is_refused() -> None:
    raw = body("id", "email", unique_keys=[["email"], []])
    with pytest.raises(ValueError) as caught:
        SlayerDataset.model_validate(raw)
    assert "unique" in key_refusal(caught.value).lower()


async def _saved(base: Path, dataset: SlayerDataset) -> SlayerDataset | None:
    storage = await store_with_datasource("yaml", base)
    async with owned_query_engine(storage=storage) as engine:
        await engine.save_dataset(dataset)
    return await reopen("yaml", base).get_dataset("lines", data_source=DS)


def test_an_empty_primary_key_means_none(tmp_path: Path) -> None:
    """``primary_key: []`` declares no primary key, and the dataset's dump reads back unchanged."""
    dataset = SlayerDataset.model_validate(body("id", "email", primary_key=[]))
    assert dataset.primary_key == []
    loaded = asyncio.run(_saved(tmp_path / "engine", dataset))
    assert loaded is not None
    assert loaded.primary_key == []
    dumped = loaded.model_dump()
    assert SlayerDataset.model_validate(dumped).model_dump() == dumped
    client = TestClient(create_app(storage=asyncio.run(store_with_datasource("yaml", tmp_path / "rest"))))
    response = client.post("/datasets", json=loaded.model_dump(mode="json"))
    assert response.status_code == 200, response.text
    got = client.get("/datasets/lines")
    assert got.status_code == 200, got.text
    assert not got.json().get("primary_key")


def test_members_match_case_insensitively_when_not_exact() -> None:
    """``EMAIL`` names the field ``email``; with both spellings declared each names its own field."""
    SlayerDataset.model_validate(body("id", "email", unique_keys=[["EMAIL"]]))
    SlayerDataset.model_validate(body("id", "email", "EMAIL", unique_keys=[["email", "EMAIL"]]))


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_case_insensitive_member_is_saved_in_the_fields_spelling(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    async with owned_query_engine(storage=storage) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(body("id", "email", unique_keys=[["EMAIL"]])))
    loaded = await reopen(kind, tmp_path).get_dataset("lines", data_source=DS)
    assert loaded is not None
    assert loaded.unique_keys == [["email"]]
    assert stored_dataset(kind, tmp_path, "lines")["unique_keys"] == [["email"]]


@pytest.mark.parametrize("refused", [MISSING, REPEATED], ids=["missing-member", "repeated-member"])
async def test_the_engine_save_refuses_and_stores_nothing(tmp_path: Path, refused: dict[str, Any]) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    with pytest.raises(ValueError) as caught:  # refused as the save's dataset is built, before anything is written
        SlayerDataset.model_validate(refused)
    key_refusal(caught.value)
    assert await storage.get_dataset("lines", data_source=DS) is None


@pytest.mark.parametrize(("refused", "member"), [(MISSING, "phone"), (REPEATED, "email")],
                         ids=["missing-member", "repeated-member"])
def test_a_rest_save_refuses(tmp_path: Path, refused: dict[str, Any], member: str) -> None:
    client = TestClient(create_app(storage=asyncio.run(store_with_datasource("yaml", tmp_path))))
    response = client.post("/datasets", json=refused)
    assert response.status_code in (400, 422), response.text
    detail = response.json()["detail"]
    texts = [d["msg"] for d in detail] if isinstance(detail, list) else [detail]
    assert not any("Unknown key" in t for t in texts), texts
    assert any(member in t.lower() for t in texts), texts
    assert client.get("/datasets/lines").status_code == 404


# --------------------------------------------------------------------------- #
# A restated unique key warns
# --------------------------------------------------------------------------- #
RESTATED = [
    pytest.param(body("a", "b", unique_keys=[["a", "b"], ["b", "a"]]), ["a", "b"], id="restates-a-unique-key"),
    pytest.param(body("a", "b", primary_key=["a"], unique_keys=[["a"]]), ["a"], id="restates-the-primary-key"),
]


@pytest.mark.parametrize(("restated", "key"), RESTATED)
async def test_a_restated_unique_key_warns(tmp_path: Path, restated: dict[str, Any], key: list[str]) -> None:
    """Scenario: A restated unique key warns."""
    storage = await store_with_datasource("yaml", tmp_path)
    out: list[SlayerWarning] = []
    async with owned_query_engine(storage=storage) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(restated), warnings_out=out)
    assert len(out) == 1, out
    assert names_key(out[0].model_dump(mode="json"), key), out[0]
    loaded = await storage.get_dataset("lines", data_source=DS)
    assert loaded is not None
    assert loaded.unique_keys == restated["unique_keys"]


@pytest.mark.parametrize(("restated", "key"), RESTATED)
async def test_a_restated_unique_key_warns_on_the_python_channel(
    tmp_path: Path, restated: dict[str, Any], key: list[str],
) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    async with owned_query_engine(storage=storage) as engine:
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            await engine.save_dataset(SlayerDataset.model_validate(restated))
    found = [p for w in caught if isinstance(p := getattr(w.message, "payload", None), SlayerWarning)]
    assert len(found) == 1, [str(w.message) for w in caught]
    assert names_key(found[0].model_dump(mode="json"), key), found[0]


@pytest.mark.parametrize(("restated", "key"), RESTATED)
def test_a_restated_unique_key_warns_over_rest(tmp_path: Path, restated: dict[str, Any], key: list[str]) -> None:
    client = TestClient(create_app(storage=asyncio.run(store_with_datasource("yaml", tmp_path))))
    response = client.post("/datasets", json=restated)
    assert response.status_code == 200, response.text
    found = response.json()["warnings"]
    assert len(found) == 1, found
    assert names_key(found[0], key), found[0]


@pytest.mark.parametrize(
    ("attribute", "replacement"),
    [("primary_key", "SlayerDataset.primary_key"), ("unique", "SlayerDataset.unique_keys")],
)
def test_a_fields_key_flag_deprecation_names_the_datasets_key(attribute: str, replacement: str) -> None:
    dataset = SlayerDataset.model_validate(body("id", primary_key=["id"]))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        getattr(dataset.fields[0], attribute)
    messages = [str(w.message) for w in caught]
    assert any(f"DatasetField.{attribute} is deprecated" in m and f"use {replacement} instead" in m for m in messages), (
        messages
    )
