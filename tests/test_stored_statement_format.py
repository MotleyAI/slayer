"""A dataset's statement text is stored in its ``SLAYER`` entry, in a version-6 payload (spec: models/stored-format ›
A dataset's statement text is stored in the SLAYER entry)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core import slayer_extension as ext
from slayer.core.models import SlayerDataset
from tests._stored_format_fixtures import (
    DS,
    STORAGES,
    dataset_documents,
    entry_names,
    hand_edit_stage,
    model_documents,
    reopen,
    save_in_own_model,
    slayer_entry,
    store_with_datasource,
    stored_dataset,
    table_dataset,
    texts,
    validate_dataset_document,
    validate_split_model,
)

STATEMENT = 'SELECT "orders".status, COUNT(*) AS n\nFROM orders  GROUP BY 1'
STAGE = {"population": "orders", "dimensions": ["orders.status"], "metrics": [{"metric": "count(*)", "alias": "n"}]}


@pytest.fixture(params=STORAGES)
def kind(request: pytest.FixtureRequest) -> str:
    return request.param


def by_status(*, statement: str | None = STATEMENT, **extra: Any) -> SlayerDataset:
    text = {} if statement is None else {"source_statement": statement}
    return SlayerDataset.model_validate({"name": "by_status", "data_source": DS, "source_queries": [STAGE],
                                         **text, **extra})


async def stored_store(kind: str, base: Path) -> Any:
    storage = await store_with_datasource(kind, base, data_source=DS)
    await storage.save_dataset(table_dataset("orders", fields=["id", "status"], primary_key=["id"]), _validate=False)
    return storage


def payload(kind: str, base: Path, name: str = "by_status") -> dict[str, Any]:
    entry = slayer_entry(stored_dataset(kind, base, name, data_source=DS))
    assert entry is not None
    return entry


def assert_ossie_valid(kind: str, base: Path) -> None:
    for doc in model_documents(kind, base, data_source=DS).values():
        validate_split_model(doc)
    for doc in dataset_documents(kind, base, data_source=DS).values():
        validate_dataset_document(doc)


def _stages(dataset: SlayerDataset) -> list[dict[str, Any]]:
    return [q.model_dump(mode="json", exclude_none=True) for q in dataset.source_queries or []]


# --------------------------------------------------------------------------- #
# A statement text round-trips
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("placement", ["standalone", "in a document"])
async def test_a_statement_text_round_trips(tmp_path: Path, kind: str, placement: str) -> None:
    storage = await stored_store(kind, tmp_path)
    dataset = by_status()
    if placement == "standalone":
        await storage.save_dataset(dataset, _validate=False)
    else:
        await save_in_own_model(storage, dataset, model="reports")
    entry = payload(kind, tmp_path)
    assert entry["version"] == 6
    assert entry["source"]["source_statement"] == STATEMENT
    assert stored_dataset(kind, tmp_path, "by_status", data_source=DS)["source"] == "by_status"
    assert_ossie_valid(kind, tmp_path)
    loaded = await reopen(kind, tmp_path).get_dataset("by_status", data_source=DS)
    assert loaded is not None
    assert loaded.source_statement == STATEMENT
    assert _stages(loaded) == _stages(dataset)


def placed(kind: str, base: Path) -> list[str]:
    """The models whose document holds ``by_status``."""
    return sorted(m for m, doc in model_documents(kind, base, data_source=DS).items() if "by_status" in entry_names(doc))


async def assert_text_kept(kind: str, base: Path) -> None:
    loaded = await reopen(kind, base).get_dataset("by_status", data_source=DS)
    assert loaded is not None
    assert loaded.source_statement == STATEMENT
    assert _stages(loaded) == _stages(by_status())
    assert payload(kind, base)["source"]["source_statement"] == STATEMENT


async def test_a_move_into_a_document_and_between_models_keeps_the_text(tmp_path: Path, kind: str) -> None:
    storage = await stored_store(kind, tmp_path)
    await storage.save_dataset(by_status(), _validate=False)
    assert placed(kind, tmp_path) == [DS]
    await storage.create_semantic_model(data_source=DS, name="reports", datasets=["by_status"], layout="flat")
    assert placed(kind, tmp_path) == ["reports"]
    await assert_text_kept(kind, tmp_path)
    seed = SlayerDataset(name="archive_seed", data_source=DS, source="archive_seed")
    await storage.save_dataset(seed, _validate=False)
    await storage.create_semantic_model(data_source=DS, name="archive", datasets=[seed.name])
    await storage.edit_semantic_model("archive", data_source=DS, add_datasets=["by_status"])
    assert placed(kind, tmp_path) == ["archive"]
    await assert_text_kept(kind, tmp_path)


# --------------------------------------------------------------------------- #
# A dataset with no text is unchanged
# --------------------------------------------------------------------------- #
async def test_a_dataset_with_no_text_is_saved_byte_for_byte_at_its_version(tmp_path: Path, kind: str) -> None:
    storage = await stored_store(kind, tmp_path)
    await storage.save_dataset(by_status(statement=None), _validate=False)
    before = texts(kind, tmp_path, data_source=DS)
    fresh = reopen(kind, tmp_path)
    loaded = await fresh.get_dataset("by_status", data_source=DS)
    assert loaded is not None
    assert loaded.source_statement is None
    await fresh.save_dataset(loaded, _validate=False)
    assert texts(kind, tmp_path, data_source=DS) == before
    entry = payload(kind, tmp_path)
    assert entry["version"] == 4
    assert "source_statement" not in entry["source"]


# --------------------------------------------------------------------------- #
# A text is removed
# --------------------------------------------------------------------------- #
async def test_a_removed_text_writes_the_version_of_a_dataset_that_never_held_one(tmp_path: Path, kind: str) -> None:
    storage = await stored_store(kind, tmp_path)
    await storage.save_dataset(by_status(), _validate=False)
    await storage.save_dataset(by_status(statement=None), _validate=False)
    removed = payload(kind, tmp_path)
    other = tmp_path / "never"
    other.mkdir()
    never_storage = await stored_store(kind, other)
    await never_storage.save_dataset(by_status(statement=None), _validate=False)
    assert "source_statement" not in removed["source"]
    assert removed["version"] == payload(kind, other)["version"] == 4


# --------------------------------------------------------------------------- #
# Payload versions, the fingerprint and a hand edit
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("version", [4, 5])
def test_an_older_payload_reads_as_version_6_with_no_statement_text(version: int) -> None:
    decoded = ext.decode({"version": version, "entity": "by_status", "kind": "dataset",
                          "source": {"source_queries": [STAGE]}})
    assert isinstance(decoded, ext.DatasetPayload)
    assert decoded.source.source_statement is None
    assert ext.PAYLOAD_VERSION == 6


def test_a_payload_with_a_text_holds_new_content() -> None:
    held = ext.DatasetPayload(entity="by_status",
                              source=ext.SourceStructure(source_queries=[STAGE], source_statement=STATEMENT))
    assert held.holds_new_content()
    plain = ext.DatasetPayload(entity="by_status", source=ext.SourceStructure(source_queries=[STAGE]))
    assert not plain.holds_new_content()


def test_the_fingerprint_covers_the_text() -> None:
    def fingerprint(text: str) -> str:
        decoded = ext.decode({"version": 6, "entity": "by_status", "kind": "dataset",
                              "source": {"source_queries": [STAGE], "source_statement": text}})
        return ext.fingerprint(decoded, ossie=["by_status"])

    assert fingerprint(STATEMENT) != fingerprint(STATEMENT.replace("  ", " "))


async def test_a_hand_edit_that_unapplies_the_entry_unapplies_the_text(tmp_path: Path) -> None:
    storage = await stored_store("yaml", tmp_path)
    await storage.save_dataset(by_status(), _validate=False)
    for path in Path(tmp_path, "store", "semantic_models", DS).glob("by_status.dataset.yaml"):
        path.write_text(path.read_text().replace("source: by_status", "source: main.orders"), encoding="utf-8")
    loaded = await reopen("yaml", tmp_path).get_dataset("by_status", data_source=DS)
    assert loaded is not None
    assert loaded.source_statement is None


async def test_a_hand_edited_stage_keeps_the_entry_and_its_text(tmp_path: Path) -> None:
    storage = await stored_store("yaml", tmp_path)
    await storage.save_dataset(by_status(), _validate=False)
    hand_edit_stage(str(tmp_path / "store"), "by_status", {"filters": ["orders.status = 'paid'"]}, reader="duckdb")
    loaded = await reopen("yaml", tmp_path).get_dataset("by_status", data_source=DS)
    assert loaded is not None
    assert loaded.source_statement == STATEMENT
